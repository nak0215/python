import pandas as pd
import sqlite3
import re
import os
import logging
from datetime import datetime

# ── 設定 ──
TARGET_FOLDER = r"D:\Griffin Dropbox\Harada Tetsuro\WEB\USB\WEB業務用"
LOG_FILE     = r"D:\Griffin Dropbox\Harada Tetsuro\nakashima\auto_import\auto_import.log"

# ファイル名のテンプレート（{ym}に年月が入る）
FILE_TEMPLATES = [
    "{ym}売上集計.xlsx",
    "PYRENEX {ym}売上集計.xls",
]

logging.basicConfig(
    filename=LOG_FILE,
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    encoding="utf-8"
)

def get_brand_map():
    return {
        "72": "Owen Barry", "52": "Crockett&Jones", "69": "PYRENEX", "01": "BARBARIAN",
        "71": "BEORMA", "04": "SETTLER", "10": "McROSTIE", "70": "William Lockie",
        "53": "PASHMINA", "30": "WHITEHOUSE COX", "08": "Anderson & Co",
        "68": "FILSON", "59": "CANADA GOOSE", "35": "Northern Watters Knitwear"
    }

def get_db_path(db_filename):
    c_path = os.path.join('C:/Griffin Dropbox/Harada Tetsuro/nakashima/DB', db_filename)
    d_path = os.path.join('D:/Griffin Dropbox/Harada Tetsuro/nakashima/DB', db_filename)
    if os.path.exists(c_path):
        return c_path
    elif os.path.exists(d_path):
        return d_path
    else:
        return db_filename

def storejudge(row):
    val = str(row['受注№'])
    if '-' in val:
        return 'FRAME楽天'
    nums = re.findall(r"(\d+)", val)
    for n in nums:
        if int(n) >= 2000001:
            return 'PYRENEXJP'
    return 'FRAME'

def process_file_auto(filename):
    """process_file のmessagebox無し版（ログ出力のみ）"""
    match = re.search(r"(\d{4})年(\d{1,2})月", filename)
    if not match:
        logging.warning(f"ファイル名に年月が含まれていないためスキップ: {filename}")
        return
    year, month = int(match.group(1)), int(match.group(2))

    db_name = get_db_path("frame.db")
    conn = sqlite3.connect(db_name)
    cursor = conn.cursor()
    cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='orders'")
    if not cursor.fetchone():
        empty_df = pd.DataFrame(columns=[
            "受注№", "受注日", "年齢", "性別", "品番", "品名", "色", "サイズ",
            "税抜金額", "税込金額", "居住地", "支払方法", "年", "月", "点数", "ギフト", "ブランド"
        ])
        empty_df.to_sql("orders", conn, if_exists="fail", index=False)

    df_existing = pd.read_sql("SELECT * FROM orders", conn)

    try:
        df = pd.read_excel(filename, sheet_name=0)
    except Exception as e:
        logging.error(f"Excel読込失敗: {filename} / {e}")
        conn.close()
        return

    column_indices = {
        "受注日": 0, "受注№": 1, "年齢": 4, "性別": 5, "品番": 6, "品名": 7, "色": 8,
        "サイズ": 9, "税抜金額": 10, "税込金額": 11, "居住地": 12, "支払方法": 13, "ギフト": 14
    }
    selected_columns = [idx for idx in column_indices.values() if idx < len(df.columns)]
    df_selected = df.iloc[:, selected_columns]
    df_selected.columns = [name for name, idx in column_indices.items() if idx < len(df.columns)]

    df_selected.loc[df_selected["品番"].notna(), "品番"] = (
        df_selected.loc[df_selected["品番"].notna(), "品番"].astype(str).str.zfill(12)
    )
    df_selected = df_selected.dropna(subset=["受注№", "受注日"])
    df_selected["受注日"] = pd.to_numeric(df_selected["受注日"], errors="coerce").astype("Int64")
    df_selected["年齢"] = pd.to_numeric(df_selected["年齢"], errors="coerce").astype("Int64")
    df_selected["税込金額"] = pd.to_numeric(df_selected["税込金額"], errors="coerce")
    df_selected["税抜金額"] = df_selected["税抜金額"].round(0).astype("Int64")

    if "品名" in df_selected.columns and "品番" in df_selected.columns:
        df_selected.loc[df_selected["品名"] == "送料", "品番"] = "979900010199"

    brand_map = get_brand_map()
    df_selected["ブランド"] = df_selected["品番"].astype(str).str[:2].map(brand_map).fillna("その他")

    last_positive_date = None
    for idx, row in df_selected.iterrows():
        if row["税込金額"] >= 0:
            last_positive_date = row["受注日"]
        else:
            if last_positive_date is not None:
                df_selected.at[idx, "受注日"] = last_positive_date

    df_selected["年"] = year
    df_selected["月"] = month
    df_selected["点数"] = df_selected["税込金額"].apply(lambda x: -1 if x < 0 else 1)
    df_selected["店舗区分"] = df_selected.apply(storejudge, axis=1)

    gift_items = ["909900220199", "909900250199", "699900030199"]
    gift_orders_by_item = df_selected[df_selected["品番"].astype(str).isin(gift_items)]["受注№"].unique()
    has_ribbon = df_selected["ギフト"].fillna("").astype(str).str.contains("リボン")
    df_selected["ギフト"] = (
        df_selected["受注№"].isin(gift_orders_by_item) | has_ribbon
    ).astype(int)

    compare_cols = ["受注№", "品番", "税込金額"]
    compare_cols = [c for c in compare_cols if c in df_selected.columns and c in df_existing.columns]
    df_selected[compare_cols] = df_selected[compare_cols].astype(str)
    df_existing[compare_cols] = df_existing[compare_cols].astype(str)

    df_selected = pd.merge(
        df_selected, df_existing[compare_cols].drop_duplicates(),
        on=compare_cols, how="left", indicator=True
    )
    df_selected = df_selected[df_selected["_merge"] == "left_only"].drop(columns=["_merge"])

    if df_selected.empty:
        logging.info(f"新規データなし: {filename}")
    else:
        df_selected.to_sql("orders", conn, if_exists="append", index=False)
        logging.info(f"新規データ {len(df_selected)} 件を登録: {filename}")

    df_all = pd.read_sql("SELECT * FROM orders", conn)
    df_all.to_csv("frame_全データ出力.csv", index=False, encoding="utf-8-sig")
    conn.close()

def main():
    if not os.path.exists(TARGET_FOLDER):
        logging.error(f"対象フォルダが存在しません: {TARGET_FOLDER}")
        return

    # 処理日の前日の年月を取得（例: 7/1に実行 → 2026年6月）
    yesterday = datetime.now() - pd.Timedelta(days=1)
    ym_str = f"{yesterday.year}年{yesterday.month}月"

    targets = []
    for template in FILE_TEMPLATES:
        fname = template.format(ym=ym_str)
        full_path = os.path.join(TARGET_FOLDER, fname)
        if os.path.exists(full_path):
            targets.append(full_path)
        else:
            logging.warning(f"対象ファイルが見つかりません: {full_path}")

    if not targets:
        logging.info(f"処理対象ファイルなし（{ym_str}）")
        return

    for full_path in targets:
        fname = os.path.basename(full_path)
        try:
            process_file_auto(full_path)
        except Exception as e:
            logging.error(f"処理失敗: {fname} / {e}")

if __name__ == "__main__":
    main()