import tkinter as tk
from tkinter import ttk, filedialog, messagebox
import pandas as pd
import numpy as np
import sqlite3
import re
import os

def get_brand_map():
    return {
        "72": "Owen Barry",
        "52": "Crockett&Jones",
        "69": "PYRENEX",
        "01": "BARBARIAN",
        "71": "BEORMA",
        "04": "SETTLER",
        "10": "McROSTIE",
        "70": "William Lockie",
        
        "53": "PASHMINA",
        "30": "WHITEHOUSE COX",
        "08": "Anderson & Co",
        "68": "FILSON",
        "59": "CANADA GOOSE",
        "35": "Northern Watters Knitwear"
    }

def get_db_path(db_filename):
    c_path = os.path.join('C:/Users/webma/Griffin Dropbox/Harada Tetsuro/nakashima/DB', db_filename)
    d_path = os.path.join('D:/Users/webma/Griffin Dropbox/Harada Tetsuro/nakashima/DB', db_filename)
    if os.path.exists(c_path):
        return c_path
    elif os.path.exists(d_path):
        return d_path
    else:
        return db_filename  # カレントディレクトリ

#店舗区分判定関数
def storejudge(row):
    val = str(row['受注№'])
    if '-' in val:
        return 'FRAME楽天'
    nums = re.findall(r"(\d+)", val)
    for n in nums:
        if int(n) >= 2000001:
            return 'PYRENEXJP'
    return 'FRAME'

def process_file(filename):

    match = re.search(r"(\d{4})年(\d{1,2})月", filename)
    if not match:
        messagebox.showerror("エラー", "ファイル名に年と月が含まれていません")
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
    df = pd.read_excel(filename, sheet_name=0)

    # 列の順番に基づいてデータを選択
    column_indices = {
        "受注日": 0,
        "受注№": 1,
        "年齢": 4,
        "性別": 5,
        "品番": 6,
        "品名": 7,
        "色": 8,
        "サイズ": 9,
        "税抜金額": 10,
        "税込金額": 11,
        "居住地": 12,
        "支払方法": 13,
        "ギフト": 14
    }

    # 必要な列をインデックスで選択
    selected_columns = [index for index in column_indices.values() if index < len(df.columns)]
    df_selected = df.iloc[:, selected_columns]
    print("デバッグ情報: 選択された列")
    print(df_selected.columns)

    # 列名を設定
    df_selected.columns = [name for name, index in column_indices.items() if index < len(df.columns)]

    # 必要に応じてデータ型を変換
    df_selected.loc[df_selected["品番"].notna(), "品番"] = (
        df_selected.loc[df_selected["品番"].notna(), "品番"]
        .astype(str).str.zfill(12)
    )
    df_selected = df_selected.dropna(subset=["受注№", "受注日"])
    df_selected["受注日"] = pd.to_numeric(df_selected["受注日"], errors="coerce").astype("Int64")
    df_selected["年齢"] = pd.to_numeric(df_selected["年齢"], errors="coerce").astype("Int64")
    df_selected["税込金額"] = pd.to_numeric(df_selected["税込金額"], errors="coerce")
    df_selected["税抜金額"] = df_selected["税抜金額"].round(0).astype("Int64")

    # "品名" が "送料" の場合に "品番" を "979900010199" に設定
    if "品名" in df_selected.columns and "品番" in df_selected.columns:
        df_selected.loc[df_selected["品名"] == "送料", "品番"] = "979900010199"

    # ブランド名追加
    brand_map = get_brand_map()
    df_selected["ブランド"] = df_selected["品番"].astype(str).str[:2].map(brand_map).fillna("その他")


    # マイナス金額補完処理（前の販売日コピー）
    last_positive_date = None
    for idx, row in df_selected.iterrows():
        if row["税込金額"] >= 0:
            last_positive_date = row["受注日"]
        else:
            if last_positive_date is not None:
                df_selected.at[idx, "受注日"] = last_positive_date

    # その他の処理を続行
    df_selected["年"] = year
    df_selected["月"] = month
    df_selected["点数"] = df_selected["税込金額"].apply(lambda x: -1 if x < 0 else 1)
    # 店舗区分をstorejudgeで判定し追加
    df_selected["店舗区分"] = df_selected.apply(storejudge, axis=1)

    # ギフト対象品番
    gift_items = ["909900220199", "909900250199", "699900030199"]
    # 品番によるギフト判定
    gift_orders_by_item = df_selected[df_selected["品番"].astype(str).isin(gift_items)]["受注№"].unique()
    # ギフトリボンに「リボン」が含まれるかどうか（NaNを除外して文字列として検索）
    has_ribbon = df_selected["ギフト"].fillna("").astype(str).str.contains("リボン")
    # ギフトフラグ設定
    df_selected["ギフト"] = (
        df_selected["受注№"].isin(gift_orders_by_item) | has_ribbon
    ).astype(int)


    compare_cols = ["受注№", "品番", "税込金額"]
    compare_cols = [col for col in compare_cols if col in df_selected.columns and col in df_existing.columns]
    df_selected[compare_cols] = df_selected[compare_cols].astype(str)
    df_existing[compare_cols] = df_existing[compare_cols].astype(str)

    df_selected = pd.merge(
        df_selected,
        df_existing[compare_cols].drop_duplicates(),
        on=compare_cols,
        how="left",
        indicator=True
    )
    df_selected = df_selected[df_selected["_merge"] == "left_only"].drop(columns=["_merge"])

    if df_selected.empty:
        messagebox.showinfo("結果", "✅ 新規データはありませんでした。")
    else:
        df_selected.to_sql("orders", conn, if_exists="append", index=False)
        diff_csv = f"{year}年{month}月_差分出力.csv"
        #df_selected.to_csv(diff_csv, index=False, encoding="utf-8-sig")
        messagebox.showinfo("完了", f"✅ 新規データ {len(df_selected)} 件を登録しました。差分CSV: {diff_csv}")

    df_all = pd.read_sql("SELECT * FROM orders", conn)
    df_all.to_csv("frame_全データ出力.csv", index=False, encoding="utf-8-sig")
    conn.close()

def process_aoyama_file(filename):

    # ファイル名からの年月取得を削除し、登録日時列から取得
    try:
        df = pd.read_csv(filename, dtype=str, encoding="cp932")
    except Exception as e:
        messagebox.showerror("エラー", f"CSVファイルの読込に失敗しました: {e}")
        return

    # ── product.db からカラー名マップを取得 ──
    try:
        conn_prod = sqlite3.connect(get_db_path("product.db"))
        df_prod_color = pd.read_sql("SELECT 品番CD, カラーNO, カラー名 FROM products", conn_prod)
        conn_prod.close()
        # カラーNOのみゼロ埋め（1桁の場合があるため）
        df_prod_color["品番CD"] = df_prod_color["品番CD"].astype(str)
        df_prod_color["カラーNO"] = df_prod_color["カラーNO"].astype(str).str.zfill(2)
        df_prod_color["結合キー10"] = df_prod_color["品番CD"] + df_prod_color["カラーNO"]
        df_prod_color = df_prod_color.dropna(subset=["カラー名"]).drop_duplicates(subset=["結合キー10"])
        color_map = df_prod_color.set_index("結合キー10")["カラー名"].to_dict()
    except Exception as e:
        print(f"product.db カラー名取得エラー: {e}")
        color_map = {}

    db_name = get_db_path("store.db")
    conn = sqlite3.connect(db_name)
    cursor = conn.cursor()

    # 全テーブルを事前に作成
    for table_name in STORE_NAME_TO_TABLE.values():
        cursor.execute(f"""
            CREATE TABLE IF NOT EXISTS {table_name} (
                品番 TEXT,
                品名 TEXT,
                色 TEXT,
                サイズ TEXT,
                税抜金額 INTEGER,
                税込金額 INTEGER,
                点数 INTEGER,
                年 INTEGER,
                月 INTEGER,
                受注日 INTEGER,
                ブランド TEXT
            )
        """)
        # 受注日列が無ければ追加
        cursor.execute(f"PRAGMA table_info({table_name})")
        existing_cols = [row[1] for row in cursor.fetchall()]
        if "受注日" not in existing_cols:
            cursor.execute(f"ALTER TABLE {table_name} ADD COLUMN 受注日 INTEGER")
    conn.commit()

    required_cols = ["商品コード", "商品名", "販売単価", "金額", "売上数量"]
    missing_cols = [col for col in required_cols if col not in df.columns]
    if missing_cols:
        messagebox.showerror("エラー", f"列名が不足しています: {missing_cols}")
        conn.close()
        return

    # 店舗名ごとにグループ化して処理
    skipped_stores = set()
    total_inserted = 0

    for store_name, df_store in df.groupby("店舗名"):
        store_name = str(store_name).strip().replace("　", "")
        table_name = STORE_NAME_TO_TABLE.get(store_name)

        if not table_name:
            skipped_stores.add(store_name)
            continue

        df_store = df_store.copy()

        # ── 商品コードが空の行は最初に除外 ──
        df_store = df_store[
            df_store["商品コード"].notna() &
            (df_store["商品コード"].astype(str).str.strip() != "") &
            (df_store["商品コード"].astype(str).str.strip() != "0")
        ].copy()

        # ── 取消・返品処理 ──
        if "販売区分" in df_store.columns and "登録日時" in df_store.columns:
            df_store["_販売区分"] = df_store["販売区分"].astype(str).str.strip()
            df_store["_日付"] = pd.to_datetime(df_store["登録日時"], errors="coerce").dt.date
            df_store["_売上数量"] = pd.to_numeric(df_store["売上数量"], errors="coerce").fillna(0).astype(float)  # ← floatを明示
            df_store["_金額"] = pd.to_numeric(df_store["金額"], errors="coerce").fillna(0).astype(float)          # ← floatを明示
            df_store["_元数量"] = df_store["_売上数量"].copy()


            # 取消・返品行を1行ずつ処理
            cancel_rows = df_store[df_store["_販売区分"].isin(["取消", "返品"])].copy()

            matched_cancel_idx = set()

            for c_idx, c_row in cancel_rows.iterrows():
                code     = c_row["商品コード"]
                dt       = c_row["_日付"]
                c_qty    = c_row["_売上数量"]
                c_kingaku = c_row["_金額"]
                # 単価を計算（取消行の金額÷数量）
                c_unit = c_kingaku / c_qty if c_qty > 0 else None

                # 同じ商品コード×日付×単価の売上行を探す
                if c_unit is not None:
                    sale_unit = (
                        df_store["_金額"] / df_store["_売上数量"].replace(0, float('nan'))
                    ).round(0)

                    target_idx = df_store[
                        (df_store["_販売区分"] == "売上") &
                        (df_store["商品コード"] == code) &
                        (df_store["_日付"] == dt) &
                        (df_store["_売上数量"] > 0) &
                        (sale_unit == round(c_unit))
                    ].index

                if len(target_idx) == 0:
                    # 対応する売上が見つからない → 取消・返品行を残す
                    continue

                remaining = c_qty
                for idx in target_idx:
                    if remaining <= 0:
                        break
                    current_qty = df_store.at[idx, "_売上数量"]
                    subtract = min(current_qty, remaining)
                    df_store.at[idx, "_売上数量"] -= subtract
                    remaining -= subtract

                if remaining == 0:
                    # 全て相殺 → 取消・返品行を除外
                    matched_cancel_idx.add(c_idx)
                else:
                    # 相殺しきれない → 残り分の数量・金額に更新して残す
                    orig_qty = c_row["_元数量"]
                    unit = c_kingaku / orig_qty if orig_qty > 0 else 0
                    df_store.at[c_idx, "_売上数量"] = remaining
                    df_store.at[c_idx, "_金額"]    = round(unit * remaining)
                    df_store.at[c_idx, "売上数量"]  = remaining
                    df_store.at[c_idx, "金額"]      = round(unit * remaining)
                    # matched_cancel_idxには追加しない（残す）
 
            # 単価計算・金額再計算
            unit_price = df_store["_金額"] / df_store["_元数量"].replace(0, pd.NA)
            sale_now = df_store["_販売区分"] == "売上"
            df_store.loc[sale_now, "_金額"] = (
                unit_price.loc[sale_now] * df_store.loc[sale_now, "_売上数量"]
            ).round(0)
            df_store.loc[sale_now, "売上数量"] = df_store.loc[sale_now, "_売上数量"]
            df_store.loc[sale_now, "金額"] = df_store.loc[sale_now, "_金額"]

            # マッチした取消・返品のみ除外、数量0の売上も除外
            is_matched_cancel = df_store.index.isin(matched_cancel_idx)
            is_sale_zero = sale_now & (df_store["_売上数量"] <= 0)
            df_store = df_store[~is_matched_cancel & ~is_sale_zero].copy()

            df_store = df_store.drop(
                columns=["_販売区分", "_日付", "_売上数量", "_金額", "_元数量"],
                errors="ignore"
            )
            
            # ── 販売区分が返品・取消の場合、売上数量・金額をマイナスに変換 ──
            minus_mask = df_store["販売区分"].str.strip().isin(["返品", "取消"])
            df_store.loc[minus_mask, "売上数量"] = (
                pd.to_numeric(df_store.loc[minus_mask, "売上数量"], errors="coerce").fillna(0) * -1
            )
            df_store.loc[minus_mask, "金額"] = (
                pd.to_numeric(df_store.loc[minus_mask, "金額"], errors="coerce").fillna(0) * -1
            )

        df_selected = pd.DataFrame()
        df_selected["品番"] = (
            pd.to_numeric(df_store["商品コード"], errors="coerce")
            .fillna(0)
            .astype(int)
            .astype(str)
            .str.zfill(12)
        )
        df_selected["税抜金額"] = pd.to_numeric(df_store["金額"], errors="coerce").fillna(0).astype(int)
        df_selected["点数"] = pd.to_numeric(df_store["売上数量"], errors="coerce").fillna(0).astype(int)

        def parse_product_name(s):
            if pd.isna(s):
                return ("", "", "")
            parts = s.rsplit('/', 2)
            if len(parts) == 3:
                pname, color, size = parts
            elif len(parts) == 2:
                pname, color = parts
                size = ''
            else:
                pname = parts[0]
                color = ''
                size = ''
            return pname, color, size

        parsed = df_store["商品名"].apply(parse_product_name)
        df_selected["品名"] = parsed.apply(lambda x: x[0])
        df_selected["色"]   = parsed.apply(lambda x: x[1])

        def convert_size(val):
            if isinstance(val, str) and val.endswith('H') and val[:-1].isdigit():
                return str(float(val[:-1]) + 0.5)
            return val
        df_selected["サイズ"] = parsed.apply(lambda x: convert_size(x[2])).values

        df_selected = df_selected[df_selected["点数"] != 0].copy()

        # ── product.db の「カラー名」で色を上書き（10桁の品番でマッチ） ──
        df_store_filtered = df_store.loc[df_selected.index]
        df_selected["品番10"] = df_store_filtered["商品コード"].astype(str).str[:10]
        mapped_color = df_selected["品番10"].map(color_map)
        df_selected["色"] = mapped_color.fillna(df_selected["色"])
        df_selected = df_selected.drop(columns=["品番10"])

        # ── 登録日時から行ごとに年・月・受注日を取得 ──
        dt_parsed = pd.to_datetime(df_store_filtered["登録日時"], errors="coerce")
        df_selected["年"]    = dt_parsed.dt.year.astype("Int64").values
        df_selected["月"]    = dt_parsed.dt.month.astype("Int64").values
        df_selected["受注日"] = dt_parsed.dt.day.astype("Int64").values



        def calc_tax(price, y, mo):
            if pd.isna(y) or pd.isna(mo):
                return 0
            y, mo = int(y), int(mo)
            if y < 2014 or (y == 2014 and mo <= 3):
                rate = 1.05
            elif (y == 2014 and mo >= 4) or (2014 < y < 2019) or (y == 2019 and mo <= 9):
                rate = 1.08
            else:
                rate = 1.10
            return int(round(price * rate))

        df_selected["税込金額"] = df_selected.apply(
            lambda row: calc_tax(row["税抜金額"], row["年"], row["月"]),
            axis=1
        )

        brand_map = get_brand_map()
        df_selected["ブランド"] = df_selected["品番"].astype(str).str[:2].map(brand_map).fillna("その他")

        try:
            df_selected.to_sql(table_name, conn, if_exists="append", index=False)
            total_inserted += len(df_selected)
        except Exception as e:
            messagebox.showerror("エラー", f"{store_name} のDB登録に失敗しました: {e}")


        # 各テーブルの全データをCSV出力
        conn = sqlite3.connect(db_name)
        for table_name in STORE_NAME_TO_TABLE.values():
            try:
                df_all = pd.read_sql(f"SELECT * FROM {table_name}", conn)
                df_all.to_csv(
                    f"store_{table_name}_全データ出力.csv",
                    index=False, encoding="utf-8-sig"
                )
            except Exception as e:
                print(f"{table_name} のCSV出力エラー: {e}")
    conn.close()

    msg = f"✅ 合計 {total_inserted} 件を登録しました。"
    if skipped_stores:
        msg += f"\n\nスキップした店舗（STORE_NAME_TO_TABLEに未登録）:\n{', '.join(sorted(skipped_stores))}"
    messagebox.showinfo("完了", msg)



def upload_files():
    file_paths = filedialog.askopenfilenames(
        title="Excelファイルを選択してください",
        filetypes=[("Excel Files", "*.xlsx *.xls")]
    )
    if file_paths:
        for file_path in file_paths:
            process_file(file_path)
        messagebox.showinfo("完了", f"✅ {len(file_paths)} 件のファイルを処理しました。")


# ファイルの店舗名からテーブルへのマッピング
STORE_NAME_TO_TABLE = {
    "FRAME青山": "aoyama_orders",
    "FRAME": "orders",
    "銀座マロニエゲート": "ginza_orders",
    "丸の内店": "marunouchi_orders",
}

def upload_aoyama_files():
    file_paths = filedialog.askopenfilenames(
        title="店舗用CSVファイルを選択してください（ファイルの店舗名から自動判定します）",
        filetypes=[("CSV Files", "*.csv")]
    )
    if file_paths:
        for file_path in file_paths:
            process_aoyama_file(file_path)
        messagebox.showinfo("完了", f"✅ {len(file_paths)} 件のファイルを処理しました。")

def export_data(start_product_code, end_product_code):
    start_year = int(start_year_var.get())
    start_month = int(start_month_var.get())
    end_year = int(end_year_var.get())
    end_month = int(end_month_var.get())
    start_key = start_year * 100 + start_month
    end_key = end_year * 100 + end_month

    # ダウンロードフォルダのパスを取得
    folder = os.path.join(os.path.expanduser("~"), "Downloads")

    conn = sqlite3.connect(get_db_path("frame.db"))
    df = pd.read_sql("SELECT * FROM orders", conn)

    # デバッグ情報: データ型を確認
    print("デバッグ情報: データ型")
    print(df.dtypes)

    # 年と月を数値型に変換
    df["年"] = pd.to_numeric(df["年"], errors="coerce")
    df["月"] = pd.to_numeric(df["月"], errors="coerce")

    # 欠損値を確認
    print("デバッグ情報: 欠損値の数")
    print(df[["年", "月"]].isna().sum())

    # 欠損値を削除
    df = df.dropna(subset=["年", "月"])

    # 年月キーの計算
    df["年月キー"] = (df["年"].astype(int) * 100 + df["月"].astype(int)).astype("Int64")

    # デバッグ情報: 年月キーの計算結果を確認
    print("デバッグ情報: 年月キーの計算結果")
    print(df[["年", "月", "年月キー"]].head())

    # 年月でフィルタリング
    filtered_df = df[(df["年月キー"] >= start_key) & (df["年月キー"] <= end_key)].drop(columns=["年月キー"])

    # "品番" で範囲フィルタリング（入力がある場合のみ）
    if start_product_code and end_product_code:
        filtered_df = filtered_df[
            (filtered_df["品番"] >= start_product_code) & (filtered_df["品番"] <= end_product_code)
        ]

    conn.close()
    if filtered_df.empty:
        messagebox.showinfo("結果", "該当期間または指定された品番のデータはありませんでした。")
        return

    # 列の並びを変更
    desired_order = [
        "受注№", "年", "月", "受注日", "年齢", "性別", "品番", "品名", "色", "サイズ",
        "税抜金額", "税込金額", "点数", "ギフト", "支払方法","居住地" ,"ブランド"   ]
    filtered_df = filtered_df[desired_order]

    # ファイル名と保存先パスを設定
    filename = f"{start_year}年{start_month}月-{end_year}年{end_month}月_データ.xlsx"
    full_path = os.path.join(folder, filename)

    # ✅ 数値型に変換（ここを追加）
    num_cols = ["受注日", "年齢", "税抜金額", "税込金額", "点数"]
    for col in num_cols:
        if col in filtered_df.columns:
            filtered_df[col] = pd.to_numeric(filtered_df[col], errors="coerce")


    # データをExcelに保存
    filtered_df.to_excel(full_path, index=False)
    messagebox.showinfo("完了", f"✅ データをExcelに出力しました：\n{full_path}")

def get_leather_type(product_name):
    # 革の種類のキーワードリスト
    leather_keywords = [
        "SAMPL", "OXFORD", "LON/BRI", "BRITISH COUNTRY", "SHRUNKEN", "SAFARI", "DERBY", "REGENT",
        "LON", "CORDOVAN", "ST.JAMES", "GASTON", "SHRUNKEN", "HAMPSTEAD",
        "VIN BR", "HORWEEN/BRI", "BR/RUS", "PLAITED", "VTC BADALASSI", "VTC CHELSEA",
        "BADALASSI", "NATUR/BR", "NATUR", "CAN/TUS", "TUS", "RUSSET", "PLAI", "GOODWOOD",
        "FIX LEATHER", "WEBBNG", "WEBBING", "PASTURE SUEDE", "STIRRUP", "LEATHER BALM", "BR2", "BRI"
    ]
    for keyword in leather_keywords:
        # 完全一致のみ判定（部分一致しない）
        if str(product_name) == keyword:
            return keyword
    # 部分一致で判定（LONはLONDONなど先頭一致、LONGは除外）
    for keyword in leather_keywords:
        if keyword == "LON":
            s = str(product_name).upper()
            # LONDONなど先頭一致、LONGは除外
            if s.startswith("LON") and not s.startswith("LONG"):
                return keyword
            # ' LONDON'や' LON 'などもOK
            if re.search(r'\bLON', s) and not re.search(r'\bLONG', s):
                return keyword
        else:
            if keyword in str(product_name):
                return keyword
    return "その他"

def upload_product_excel():
    file_path = filedialog.askopenfilename(
        title="商品マスタExcelファイルを選択してください",
        filetypes=[("Excel Files", "*.xlsx *.xls")]
    )
    if not file_path:
        return
    # DB作成・接続
    db_name = get_db_path("product.db")
    conn = sqlite3.connect(db_name)
    cursor = conn.cursor()
    # productsテーブル作成（なければ）
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS products (
            商品名 TEXT,
            品番CD TEXT,
            カラーNO TEXT,
            カラー名 TEXT,
            サイズ数計 INTEGER,
            金額 REAL,
            革の種類 TEXT,
            ブランド TEXT,
            PRIMARY KEY (品番CD, カラーNO)
        )
    """)
    conn.commit()
    # Excel読込
    try:
        df = pd.read_excel(file_path, dtype=str)
    except Exception as e:
        messagebox.showerror("エラー", f"Excelファイルの読込に失敗しました: {e}")
        conn.close()
        return
    # 必要な列のみ抽出
    required_cols = ["商品名", "品番CD", "カラーNO", "カラー名","サイズ数計"]
    if not all(col in df.columns for col in required_cols):
        messagebox.showerror("エラー", f"列名が不足しています: {required_cols}")
        conn.close()
        return
    df = df[required_cols].copy()
    # 革の種類列追加
    df["革の種類"] = df["商品名"].apply(get_leather_type)

    # ブランド名追加
    brand_map = get_brand_map()
    df["ブランド"] = df["品番CD"].astype(str).str[:2].map(brand_map).fillna("その他")

    # DB登録（UPSERT: 金額は常に更新しない）
    inserted_or_updated = 0
    for _, row in df.iterrows():
        try:
            cursor.execute("""
                INSERT INTO products (商品名, 品番CD, カラーNO, カラー名, サイズ数計, 革の種類,ブランド)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(品番CD, カラーNO) DO UPDATE SET
                    商品名=excluded.商品名,
                    カラー名=excluded.カラー名,
                    サイズ数計=excluded.サイズ数計,
                    革の種類=excluded.革の種類,
                    ブランド=excluded.ブランド
            """, (
                row["商品名"], row["品番CD"], row["カラーNO"], row["カラー名"], row["サイズ数計"],
                row["革の種類"], row["ブランド"]
            ))
            inserted_or_updated += 1
        except Exception as e:
            print(f"登録エラー: {e}")
    conn.commit()
    messagebox.showinfo("完了", f"✅ {inserted_or_updated} 件を登録（新規または更新）しました。")
    df_all = pd.read_sql("SELECT * FROM products", conn)
    df_all.to_csv("商品マスタ.csv", index=False, encoding="utf-8-sig")
    conn.close()

def upload_price_csv():
    file_path = filedialog.askopenfilename(
        title="商品マスタ金額CSVファイルを選択してください",
        filetypes=[("CSV Files", "*.csv")]
    )
    if not file_path:
        return
    db_name = get_db_path("product.db")
    conn = sqlite3.connect(db_name)
    cursor = conn.cursor()
    # === テーブルにID・商品カテゴリ・商品カテゴリ2カラムがなければ追加 ===
    cursor.execute("PRAGMA table_info(products)")
    columns = [row[1] for row in cursor.fetchall()]
    if "ID" not in columns:
        cursor.execute("ALTER TABLE products ADD COLUMN ID TEXT")
    if "商品カテゴリ" not in columns:
        cursor.execute("ALTER TABLE products ADD COLUMN 商品カテゴリ TEXT")
    if "商品カテゴリ2" not in columns:
        cursor.execute("ALTER TABLE products ADD COLUMN 商品カテゴリ2 TEXT")
    conn.commit()
    try:
        df_csv = pd.read_csv(file_path, dtype=str, encoding="cp932")
    except Exception as e:
        messagebox.showerror("エラー", f"CSVファイルの読込に失敗しました: {e}")
        conn.close()
        return
    # 必要な列名を確認
    if not ("商品コード" in df_csv.columns and "通常価格" in df_csv.columns and "商品ID" in df_csv.columns and "タグ(名称)" in df_csv.columns):
        messagebox.showerror("エラー", "CSVに必要な列（商品コード、通常価格、商品ID、タグ(名称)）がありません。")
        conn.close()
        return
    # 置換マップ
    category_map = {
        # そのまま入れるもの
        "ダウンベスト": "ダウンベスト", "ダウンジャケット": "ダウンジャケット", "財布": "財布", "ステーショナリー": "ステーショナリー", "キーケース": "キーケース", "ベルト": "ベルト", "アクセサリー": "アクセサリー", "トートバッグ": "トートバッグ", "ショルダーバッグ": "ショルダーバッグ", "リュックサック": "リュックサック", "ボストンバッグ": "ボストンバッグ", "ブリーフケース": "ブリーフケース",
        "レギュラーカラー": "レギュラーカラー","ヘンリーネック": "ヘンリーネック","クルーネック": "クルーネック","フーディ＆カーディガン": "フーディ＆カーディガン",
        "モック&タートルネック": "モック&タートルネック","Vネック": "Vネック","パンツ": "パンツ","ハーフジップネック": "ハーフジップネック",
        # 置換
        "名刺入れ": "カードケース/名刺入れ", "カードケース": "カードケース/名刺入れ","L字型ウォレット＆ケース": "財布",
        "cj_loafers": "ローファー", "cj_oxford": "オックスフォード", "cj_derby": "ダービー", "cj_monkstrap": "モンクストラップ", "cj_chelseaboots": "チェルシーブーツ", "cj_chukkaboots": "チャッカブーツ", "cj_derbyboots": "ダービーブーツ", "cj_boatshoes": "ボートシューズ",
        "CLASSIC DOWN": "ダウンジャケット","LIGHT DOWN": "ダウンジャケット","WIND BREAKER": "ウインドブレーカー","TEXTILE": "テキスタイル"
    }
    leather_map = {
        "cj_calf": "カーフ", "cj_antiquecalf": "アンティークカーフ", "cj_countrycalf": "カントリーカーフ", "cj_waxcalf": "ワックスカーフ", "cj_scotchgrain": "スコッチグレイン", "cj_calfsuede": "カーフスエード", "cj_roughoutsuede": "ラフアウトスエード", "cj_suede": "スエード", "cj_cordovan": "シェルコードヴァン"
    }
    # DBから既存データ取得
    df_db = pd.read_sql("SELECT * FROM products", conn)
    update_count = 0
    for idx, row in df_csv.iterrows():
        code8 = str(row["商品コード"])[:8]
        price_str = row["通常価格"]
        id_val = row.get("商品ID", None)
        tag_val = row.get("タグ(名称)", None)
        # 商品カテゴリ変換
        category_val = None
        leather_val = None
        if tag_val:
            tag_list = [t.strip() for t in str(tag_val).split(",")]
            # category_mapのキーに該当するものを抽出
            cat_keys = [t for t in tag_list if t in category_map]
            if cat_keys:
                category_val = category_map[cat_keys[0]]  # 最初に見つかったもの
            # leather_mapのキーに該当するものを抽出
            leather_keys = [t for t in tag_list if t in leather_map]
            if leather_keys:
                leather_val = leather_map[leather_keys[0]]  # 最初に見つかったもの
        # 商品カテゴリ2の決定（優先度順：3 > 2 > 1）
        category_val2 = None
        # 優先度1：フレームオーダーモデル
        if "フレームオーダーモデル" in df_csv.columns:
            frame_order_val = row.get("フレームオーダーモデル", None)
            if pd.notna(frame_order_val) and str(frame_order_val).strip() != "":
                category_val2 = "FRAME限定"
        # 優先度2：handgradecollection
        if tag_val:
            tag_list = [t.strip() for t in str(tag_val).split(",")]
            if "cj_handgradecollection" in tag_list:
                category_val2 = "ハンドグレード"
        # 優先度3：cj_cordovan（最優先）
        if tag_val:
            tag_list = [t.strip() for t in str(tag_val).split(",")]
            if "cj_cordovan" in tag_list:
                category_val2 = "コードバン"
        try:
            price = float(price_str)
            price_wo_tax = round(price / 1.1)
        except (ValueError, TypeError):
            continue  # 金額が変換できない場合はスキップ
        # DB内で品番CDの上8桁が一致する行を抽出
        mask = df_db["品番CD"].str[:8] == code8
        if mask.any():
            df_db.loc[mask, "金額"] = price_wo_tax
            if id_val is not None:
                df_db.loc[mask, "ID"] = id_val
            if category_val is not None:
                df_db.loc[mask, "商品カテゴリ"] = category_val
            if leather_val is not None:
                df_db.loc[mask, "革の種類"] = leather_val
            if category_val2 is not None:
                df_db.loc[mask, "商品カテゴリ2"] = category_val2
            update_count += mask.sum()
    # DBへ反映
    try:
        # 一時テーブルに書き出し
        df_db.to_sql("products_tmp", conn, if_exists="replace", index=False)
        # 本来のproductsテーブルを削除
        cursor.execute("DROP TABLE IF EXISTS products")
        # 主キー付きで再作成
        cursor.execute("""
            CREATE TABLE products (
                商品名 TEXT,
                品番CD TEXT,
                カラーNO TEXT,
                カラー名 TEXT,
                サイズ数計 INTEGER,
                金額 REAL,
                革の種類 TEXT,
                ブランド TEXT,
                ID TEXT,
                商品カテゴリ TEXT,
                商品カテゴリ2 TEXT,
                PRIMARY KEY (品番CD, カラーNO)
            )
        """)
        # データを移し替え
        cursor.execute("""
            INSERT INTO products (商品名, 品番CD, カラーNO, カラー名, サイズ数計, 金額, 革の種類, ブランド, ID, 商品カテゴリ, 商品カテゴリ2)
            SELECT 商品名, 品番CD, カラーNO, カラー名, サイズ数計, 金額, 革の種類, ブランド, ID, 商品カテゴリ, 商品カテゴリ2 FROM products_tmp
        """)
        cursor.execute("DROP TABLE IF EXISTS products_tmp")
        conn.commit()
        messagebox.showinfo("完了", f"✅ {update_count} 件の金額・ID・カテゴリ等を更新しました。")
    except Exception as e:
        messagebox.showerror("エラー", f"DB更新に失敗しました: {e}")
    df_all = pd.read_sql("SELECT * FROM products", conn)
    df_all.to_csv("商品マスタ.csv", index=False, encoding="utf-8-sig")
    conn.close()

def upload_category():
    file_path = filedialog.askopenfilename(
        title="商品マスタ金額CSVファイルを選択してください",
        filetypes=[("CSV Files", "*.csv")]
    )
    if not file_path:
        return
    db_name = get_db_path("product.db")
    conn = sqlite3.connect(db_name)
    cursor = conn.cursor()
    # === テーブルにID・商品カテゴリカラムがなければ追加 ===
    cursor.execute("PRAGMA table_info(products)")
    columns = [row[1] for row in cursor.fetchall()]
    if "商品カテゴリ" not in columns:
        cursor.execute("ALTER TABLE products ADD COLUMN 商品カテゴリ TEXT")
    conn.commit()
    try:
        df_csv = pd.read_csv(file_path, dtype=str, encoding="cp932")
    except Exception as e:
        messagebox.showerror("エラー", f"CSVファイルの読込に失敗しました: {e}")
        conn.close()
        return
    # 必要な列名を確認
    if not ("商品コード" in df_csv.columns and "通常価格" in df_csv.columns and "商品ID" in df_csv.columns and "タグ(名称)" in df_csv.columns):
        messagebox.showerror("エラー", "CSVに必要な列（商品コード、通常価格、商品ID、タグ(名称)）がありません。")
        conn.close()
        return
    # 置換マップ
    category_map = {
        # 置換
        "DOWN VEST": "ダウンベスト","CLASSIC DOWN": "ダウンジャケット","LIGHT DOWN": "ダウンジャケット","WIND BREAKER": "ウインドブレーカー","TEXTILE": "テキスタイル"
    }
    # DBから既存データ取得
    df_db = pd.read_sql("SELECT * FROM products", conn)
    update_count = 0
    for idx, row in df_csv.iterrows():
        code8 = str(row["商品コード"])[:8]
        tag_val = row.get("タグ(名称)", None)
        # 商品カテゴリ変換
        category_val = None
        if tag_val:
            tag_list = [t.strip() for t in str(tag_val).split(",")]
            # category_mapのキーに該当するものを抽出
            cat_keys = [t for t in tag_list if t in category_map]
            if cat_keys:
                category_val = category_map[cat_keys[0]]  # 最初に見つかったもの
        # DB内で品番CDの上8桁が一致する行を抽出
        mask = df_db["品番CD"].str[:8] == code8
        if mask.any():
            if category_val is not None:
                df_db.loc[mask, "商品カテゴリ"] = category_val
            update_count += mask.sum()
    # DBへ反映
    try:
        # 一時テーブルに書き出し
        df_db.to_sql("products_tmp", conn, if_exists="replace", index=False)
        # 本来のproductsテーブルを削除
        cursor.execute("DROP TABLE IF EXISTS products")
        # 主キー付きで再作成
        cursor.execute("""
            CREATE TABLE products (
                商品名 TEXT,
                品番CD TEXT,
                カラーNO TEXT,
                カラー名 TEXT,
                サイズ数計 INTEGER,
                金額 REAL,
                革の種類 TEXT,
                ブランド TEXT,
                ID TEXT,
                商品カテゴリ TEXT,
                商品カテゴリ2 TEXT,            
                PRIMARY KEY (品番CD, カラーNO)
            )
        """)
        # データを移し替え
        cursor.execute("""
            INSERT INTO products (商品名, 品番CD, カラーNO, カラー名, サイズ数計, 金額, 革の種類, ブランド, ID, 商品カテゴリ, 商品カテゴリ2)
            SELECT 商品名, 品番CD, カラーNO, カラー名, サイズ数計, 金額, 革の種類, ブランド, ID, 商品カテゴリ, 商品カテゴリ2 FROM products_tmp
        """)
        cursor.execute("DROP TABLE IF EXISTS products_tmp")
        conn.commit()
        messagebox.showinfo("完了", f"✅ {update_count} 件のカテゴリを更新しました。")
    except Exception as e:
        messagebox.showerror("エラー", f"DB更新に失敗しました: {e}")
    df_all = pd.read_sql("SELECT * FROM products", conn)
    df_all.to_csv("商品マスタ.csv", index=False, encoding="utf-8-sig")
    conn.close()

def download_sales_summary(selected_brand_var, mode='count'):

    # 年月・品番範囲の取得
    start_year = int(start_year_var.get())
    start_month = int(start_month_var.get())
    end_year = int(end_year_var.get())
    end_month = int(end_month_var.get())
    start_key = start_year * 100 + start_month
    end_key = end_year * 100 + end_month


    db_mode = db_select_var.get()  # ラジオボタンの値を取得
    selected_brand = selected_brand_var.get()
    # DB接続
    conn_prod = sqlite3.connect(get_db_path("product.db"))
    try:
        df_products = pd.read_sql("SELECT * FROM products", conn_prod)
    except Exception as e:
        messagebox.showerror("エラー", f"商品マスタDB読込エラー: {e}")
        conn_prod.close()
        return

    # ブランドでフィルタリング
    if selected_brand != "(すべて)":
        df_products = df_products[df_products["ブランド"] == selected_brand]


    # --- データ取得 ---
    if db_mode == "WEB":
        conn_frame = sqlite3.connect(get_db_path("frame.db"))
        try:
            df_orders = pd.read_sql("SELECT * FROM orders", conn_frame)
        except Exception as e:
            messagebox.showerror("エラー", f"WEB用DB読込エラー: {e}")
            conn_prod.close()
            conn_frame.close()
            return
        conn_frame.close()

        # === ギフト列を必ずint型(0/1)に変換 ===
        if "ギフト" in df_orders.columns:
            df_orders["ギフト"] = pd.to_numeric(df_orders["ギフト"], errors="coerce").fillna(0).astype(int)

        # === WEB時のみフィルタ適用 ===
        if "年齢" in df_orders.columns:
            df_orders["年齢"] = pd.to_numeric(df_orders["年齢"], errors="coerce")
        age = filter_age_var.get()
        if age != "ALL" and "年齢" in df_orders.columns:
            if age == "10代以下":
                df_orders = df_orders[df_orders["年齢"] < 20]
            elif age == "60代以上":
                df_orders = df_orders[df_orders["年齢"] >= 60]
            else:
                try:
                    age_num = int(age[:2])
                    df_orders = df_orders[(df_orders["年齢"] >= age_num) & (df_orders["年齢"] < age_num + 10)]
                except:
                    pass
        gender = filter_gender_var.get()
        if gender != "ALL" and "性別" in df_orders.columns:
            if gender == "男性":
                df_orders = df_orders[df_orders["性別"].isin(["RM", "M"])]
            elif gender == "女性":
                df_orders = df_orders[df_orders["性別"].isin(["RL", "L"])]
        region = filter_region_var.get()
        if region != "ALL" and "居住地" in df_orders.columns:
            region_map = {
                "北海道地方": ["北海道"],
                "東北地方": ["青森県", "岩手県", "宮城県", "秋田県", "山形県", "福島県"],
                "関東地方": ["東京都", "神奈川県", "千葉県", "埼玉県", "茨城県", "栃木県", "群馬県"],
                "中部地方": ["新潟県", "富山県", "石川県", "福井県", "山梨県", "長野県", "岐阜県", "静岡県", "愛知県"],
                "近畿地方": ["大阪府", "兵庫県", "京都府", "滋賀県", "奈良県", "和歌山県", "三重県"],
                "中国地方": ["鳥取県", "島根県", "岡山県", "広島県", "山口県"],
                "四国地方": ["徳島県", "香川県", "愛媛県", "高知県"],
                "九州地方": ["福岡県", "佐賀県", "長崎県", "熊本県", "大分県", "宮崎県", "鹿児島県", "沖縄県"],
            }
            if region in region_map:
                df_orders = df_orders[df_orders["居住地"].isin(region_map[region])]
            else:
                df_orders = df_orders[df_orders["居住地"] == region]

        def judge_rakuten(order_no):
            if pd.isna(order_no):
                return ""
            return "楽天" if "-" in str(order_no) else "自社"
        df_orders["店舗区分"] = df_orders["受注№"].apply(judge_rakuten)
        if 'filter_rakuten_var' in globals() and filter_rakuten_var.get() != "ALL":
            df_orders = df_orders[df_orders["店舗区分"] == filter_rakuten_var.get()]

        gift = filter_gift_var.get()
        if gift != "ALL" and "ギフト" in df_orders.columns:
            df_orders["ギフト"] = pd.to_numeric(df_orders["ギフト"], errors="coerce").fillna(0).astype(int)
            if gift == "あり":
                df_orders = df_orders[df_orders["ギフト"] == 1]
            elif gift == "なし":
                df_orders = df_orders[df_orders["ギフト"] == 0]

    elif db_mode == "選択":
        frame_db_sources = {
            "FRAME":     check_frame_ec_var.get(),
            "FRAME楽天": check_frame_rakuten_var.get(),
            "PYRENEXJP": check_pyrenex_ec_var.get(),
        }
        dfs = []

        if any(frame_db_sources.values()):
            conn_frame = sqlite3.connect(get_db_path("frame.db"))
            try:
                df_frame_all = pd.read_sql("SELECT * FROM orders", conn_frame)
            except Exception as e:
                messagebox.showerror("エラー", f"frame.db読込エラー: {e}")
                conn_prod.close()
                conn_frame.close()
                return
            conn_frame.close()
            for 店舗区分, selected in frame_db_sources.items():
                if selected:
                    dfs.append(df_frame_all[df_frame_all["店舗区分"] == 店舗区分])

        # ── store.db は必要なら1回だけ読む ──
        store_tables = {
            "orders":            check_fukuoka_var.get(),
            "aoyama_orders":     check_aoyama_var.get(),
            "ginza_orders":      check_ginza_var.get(),       # ← 追加
            "marunouchi_orders": check_marunouchi_var.get(),  # ← 追加
        }
        if any(store_tables.values()):
            conn_store = sqlite3.connect(get_db_path("store.db"))
            try:
                for table, selected in store_tables.items():
                    if selected:
                        try:
                            dfs.append(pd.read_sql(f"SELECT * FROM {table}", conn_store))
                        except Exception:
                            # テーブルが存在しない場合はスキップ
                            print(f"{table} が存在しないためスキップしました。")
            except Exception as e:
                messagebox.showerror("エラー", f"store.db読込エラー: {e}")
                conn_prod.close()
                conn_store.close()
                return
            conn_store.close()

        if not dfs:
            messagebox.showerror("エラー", "データソースを1つ以上チェックしてください。")
            conn_prod.close()
            return

        df_orders = pd.concat(dfs, ignore_index=True)

    else:
        messagebox.showerror("エラー", "データ種別を選択してください。")
        conn_prod.close()
        return

    # --- 以降は今まで通り ---
    # 年月キー追加
    df_orders["年"] = pd.to_numeric(df_orders["年"], errors="coerce")
    df_orders["月"] = pd.to_numeric(df_orders["月"], errors="coerce")
    df_orders = df_orders.dropna(subset=["年", "月"])
    df_orders["年月"] = df_orders["年"].astype(int).astype(str).str[-2:] + "/" + df_orders["月"].astype(int).astype(str).str.zfill(2)
    df_orders["年月キー"] = (df_orders["年"].astype(int) * 100 + df_orders["月"].astype(int)).astype("Int64")
    df_orders = df_orders[(df_orders["年月キー"] >= start_key) & (df_orders["年月キー"] <= end_key)]

    #※※※product.dbに金額が入ってないと除外される。
    # 1. 革の種類が"SAMPL"のものは除外
    df_products = df_products[df_products["革の種類"] != "SAMPL"]
    # 金額が空（NaNやNone）のものも除外
    if "金額" in df_products.columns:
        df_products = df_products[df_products["金額"].notna()]

    # frame側の品番10桁列とproduct側の結合キー列を作成
    df_orders["品番10"] = df_orders["品番"].astype(str).str[:10]
    df_products["結合キー"] = df_products["品番CD"].astype(str) + df_products["カラーNO"].astype(str).str.zfill(2)

    # 月ごとにワイド形式で集計
    if mode == 'amount':
        df_orders["点数"] = pd.to_numeric(df_orders["点数"], errors="coerce").fillna(0)
        df_orders["金額合計"] = pd.to_numeric(df_orders["税抜金額"], errors="coerce").fillna(0)
        summary = (
            df_orders.groupby(["品番10", "年月"], as_index=False)["金額合計"].sum()
        )
        value_col = "金額合計"
    else:
        df_orders["点数"] = pd.to_numeric(df_orders["点数"], errors="coerce").fillna(0)
        summary = (
            df_orders.groupby(["品番10", "年月"], as_index=False)["点数"].sum()
        )
        value_col = "点数"

    summary_pivot = summary.pivot(index="品番10", columns="年月", values=value_col)
    summary_pivot = summary_pivot.fillna(0).astype(int)
    summary_pivot.reset_index(inplace=True)

    # 商品マスタと結合
    merged = pd.merge(
        df_products,
        summary_pivot,
        left_on="結合キー",
        right_on="品番10",
        how="left"
    )
    # month_colsをここで定義
    month_cols = [col for col in summary_pivot.columns if col != "品番10"]

    # --- 追加シート: 品番CD（8桁）別 点数集計 ---
    sku_summary = None
    try:
        sku_orders = df_orders.copy()
        # ブランド絞り込みは既存と同様に適用
        if selected_brand != "(すべて)":
            sku_orders = sku_orders[sku_orders["ブランド"] == selected_brand]
        sku_orders["品番CD8"] = sku_orders["品番"].astype(str).str[:8]
        sku_orders["点数"] = pd.to_numeric(sku_orders["点数"], errors="coerce").fillna(0)
        sku_summary = sku_orders.groupby("品番CD8", as_index=False)["点数"].sum()

        if "商品名" in df_products.columns:
            df_products["品番CD8"] = df_products["品番CD"].astype(str).str[:8]
            prod_names = df_products.dropna(subset=["商品名"]).drop_duplicates(subset=["品番CD8"]).set_index("品番CD8")["商品名"].to_dict()
            sku_summary["商品名"] = sku_summary["品番CD8"].map(prod_names)
        else:
            sku_summary["商品名"] = pd.NA

        # ── 金額をproductsから取得して追加 ──
        if "金額" in df_products.columns:
            prod_prices = (
                df_products
                .dropna(subset=["金額"])
                .drop_duplicates(subset=["品番CD8"])
                .set_index("品番CD8")["金額"]
                .to_dict()
            )
            sku_summary["金額"] = sku_summary["品番CD8"].map(prod_prices)
        else:
            sku_summary["金額"] = pd.NA

        # 合計金額 = 点数 × 金額
        sku_summary["合計金額"] = (
            pd.to_numeric(sku_summary["点数"], errors="coerce") *
            pd.to_numeric(sku_summary["金額"], errors="coerce")
        ).round(0).astype("Int64")

        sku_summary = sku_summary.rename(columns={"品番CD8": "品番CD"})[
            ["品番CD", "商品名", "金額", "点数", "合計金額"]
        ]
    except Exception as e:
        print(f"品番別点数集計作成エラー: {e}")
        sku_summary = None

    # --- 追加シート: 品番×カラー別 点数集計 ---
    sku_color_summary = None
    try:
        if "色" in sku_orders.columns:
            # 品番を10桁でキー化して集計
            sku_orders["品番10"] = sku_orders["品番"].astype(str).str[:10]
            sku_color_summary = sku_orders.groupby(["品番10", "色"], as_index=False)["点数"].sum()
            # まず受注データの品名をマップ
            try:
                sku_color_summary["商品名"] = sku_color_summary["品番10"].map(
                    sku_orders.drop_duplicates("品番10").set_index("品番10")["品名"]
                )
            except Exception:
                sku_color_summary["商品名"] = pd.NA
            # productマスタに商品名があれば不足分を埋める（品番8桁でマップ）
            if "商品名" in df_products.columns:
                df_products["品番CD8"] = df_products["品番CD"].astype(str).str[:8]
                prod_names_for_color = df_products.dropna(subset=["商品名"]).drop_duplicates(subset=["品番CD8"]).set_index("品番CD8")["商品名"].to_dict()
                sku_color_summary["商品名"] = sku_color_summary["商品名"].fillna(sku_color_summary["品番10"].str[:8].map(prod_names_for_color))
            # 列名を整え、品番は10桁のまま '品番CD' 列として出力
            sku_color_summary = sku_color_summary.rename(columns={"品番10": "品番CD", "色": "カラー"})[["品番CD", "商品名", "カラー", "点数"]]
        else:
            sku_color_summary = None
    except Exception as e:
        print(f"品番別点数(カラー)集計作成エラー: {e}")
        sku_color_summary = None

    # 商品マスタに無い品番10桁を抽出
    not_in_master = set(df_orders["品番10"]) - set(df_products["結合キー"])
    if not_in_master:
        # # 上2桁が"71"のものだけ抽出
        # not_in_master_71 = sorted([code for code in not_in_master if str(code).startswith("30")])
        # msg = f"商品マスタに存在しない品番（10桁, 先頭2桁=71）: {not_in_master_71}"
        # #print(msg)
        # messagebox.showinfo("商品マスタに無い品番(71)", msg)  # 必要ならコメントアウト解除

        # --- 商品マスタに無い品番10桁のデータも出力用に作成 ---
        # 追加分もブランド・品番範囲でフィルタ
        filtered_orders = df_orders.copy()
        if selected_brand != "(すべて)":
            filtered_orders = filtered_orders[filtered_orders["ブランド"] == selected_brand]
        # 再集計
        if mode == 'amount':
            filtered_orders["点数"] = pd.to_numeric(filtered_orders["点数"], errors="coerce").fillna(0)
            filtered_orders["金額合計"] = pd.to_numeric(filtered_orders["税抜金額"], errors="coerce").fillna(0)
            summary = (
                filtered_orders.groupby(["品番10", "年月"], as_index=False)["金額合計"].sum()
            )
            value_col = "金額合計"
        else:
            filtered_orders["点数"] = pd.to_numeric(filtered_orders["点数"], errors="coerce").fillna(0)
            summary = (
                filtered_orders.groupby(["品番10", "年月"], as_index=False)["点数"].sum()
            )
            value_col = "点数"

        summary_pivot_filtered = summary.pivot(index="品番10", columns="年月", values=value_col).fillna(0).astype(int).reset_index()
        not_in_master_filtered = set(filtered_orders["品番10"]) - set(df_products["結合キー"])
        not_in_master_df = summary_pivot_filtered[summary_pivot_filtered["品番10"].isin(not_in_master_filtered)].copy()
        # 商品マスタのカラムを空欄で追加（なければ追加）
        for col in ["品番CD", "商品名", "カラー名", "金額", "カラーNO", "サイズ数計", "革の種類"]:
            if col not in not_in_master_df.columns:
                not_in_master_df[col] = pd.NA
        # 既存の品番CD/商品名/カラー名/金額はordersから埋める
        for col in ["品番CD", "商品名", "カラー名", "金額"]:
            if col == "品番CD":
                not_in_master_df[col] = not_in_master_df["品番10"].str[:8] #+ "00"
            elif col == "商品名":
                not_in_master_df[col] = not_in_master_df["品番10"].map(
                    df_orders.drop_duplicates("品番10").set_index("品番10")["品名"]
                )
            elif col == "カラー名":
                not_in_master_df[col] = not_in_master_df["品番10"].map(
                    df_orders.drop_duplicates("品番10").set_index("品番10")["色"]
                )
            elif col == "金額":
                not_in_master_df[col] = not_in_master_df["品番10"].map(
                    df_orders.drop_duplicates("品番10").set_index("品番10")["税抜金額"]
                )
        # month_colsのうち、not_in_master_dfに無い列は0で追加
        for col in month_cols:
            if col not in not_in_master_df.columns:
                not_in_master_df[col] = 0
        total_col = "金額合計" if mode == 'amount' else "点数合計"
        # 点数合計列を追加
        not_in_master_df[total_col] = not_in_master_df[month_cols].sum(axis=1)

        # 商品マスタ側と同じ列順に
        output_cols = ["品番CD", "商品名", "カラーNO", "カラー名", "サイズ数計", "金額", "革の種類"] + month_cols + [total_col]
        not_in_master_df = not_in_master_df[output_cols]
        # 既存mergedの末尾に追加
        merged = pd.concat([merged, not_in_master_df], ignore_index=True)

    # 列順序
    base_cols = ["品番CD", "商品名", "カラーNO", "カラー名", "サイズ数計", "金額", "革の種類"]
    month_cols = [col for col in summary_pivot.columns if col != "品番10"]
    output_cols = base_cols + month_cols
    merged = merged[output_cols]

    # 売上が0の場合は0を入れる
    merged[month_cols] = merged[month_cols].fillna(0).astype(int)

    total_col = "金額合計" if mode == 'amount' else "点数合計"
    merged[total_col] = merged[month_cols].sum(axis=1)
    output_cols = base_cols + month_cols + [total_col]
    merged = merged[output_cols]

    # === 点数合計列を追加 ===
    #merged["点数合計"] = merged[month_cols].sum(axis=1)
    #output_cols = base_cols + month_cols + ["点数合計"]
    #merged = merged[output_cols]
    # =======================

    # 3. ソート
    if selected_brand in ["WHITEHOUSE COX", "BEORMA"]:
        leather_order = ["BRI", "VIN BR", "NATUR", "VTC CHELSEA","VTC BADALASSI", "BADALASSI", "BR/RUS"]
        merged["__leather_order"] = merged["革の種類"].apply(
            lambda x: leather_order.index(x) if x in leather_order else len(leather_order)
        )
        merged["__品番4"] = merged["品番CD"].str[:4]
        merged = merged.sort_values(
            by=["__品番4", "__leather_order", "革の種類", "商品名", "品番CD"],
            ascending=[True, True, True, True, True]
        )
    elif selected_brand == "Crockett&Jones":
        # ソート順変更・靴メンテナンス品を除外
        cat2_order = {
            "ハンドグレード": 0,
            "コードバン":     1,
            "FRAME限定":      2,
            None:             3,
            "":               3,
        }
        conn_cat2 = sqlite3.connect(get_db_path("product.db"))
        df_cat2 = pd.read_sql("SELECT 品番CD, 商品カテゴリ, 商品カテゴリ2 FROM products", conn_cat2)
        conn_cat2.close()
        df_cat2["品番CD8"] = df_cat2["品番CD"].astype(str).str[:8]
        df_cat2 = df_cat2.drop_duplicates(subset=["品番CD8"])

        merged["品番CD8"] = merged["品番CD"].astype(str).str[:8]
        merged = pd.merge(
            merged,
            df_cat2[["品番CD8", "商品カテゴリ", "商品カテゴリ2"]],
            on="品番CD8",
            how="left"
        )
        # 靴メンテナンス品を除外
        merged = merged[
            ~(merged["商品カテゴリ"].notna() & (merged["商品カテゴリ"] == "靴メンテナンス品"))
        ].copy()

        merged["__cat2_order"] = merged["商品カテゴリ2"].apply(
            lambda x: cat2_order.get(x, 99) if pd.notna(x) else 3
        )
        merged["__品番4"] = merged["品番CD"].astype(str).str[:4]
        merged = merged.sort_values(
            by=["__cat2_order", "__品番4", "商品名", "品番CD"],
            ascending=[True, True, True, True]
        )
        # ソート後・drop前に保存
        merged["__cat2_for_color"] = merged["商品カテゴリ2"]

        merged = merged.drop(columns=["品番CD8", "商品カテゴリ", "商品カテゴリ2", "__cat2_order", "__品番4"])

    elif selected_brand == "PYRENEX":
        merged["__品番4"] = merged["品番CD"].astype(str).str[:4]
        merged = merged.sort_values(
            by=["__品番4", "商品名"],
            ascending=[True, True]
        )
        merged = merged.drop(columns=["__品番4"])
    else:
        merged = merged.sort_values(by=["品番CD"], ascending=[True])

   
    dup_cols = ["品番CD", "商品名", "金額"]
    mask = merged.duplicated(subset=dup_cols, keep='first')
    for col in dup_cols:
        merged.loc[mask, col] = pd.NA

    # ファイル名と保存先
    folder = os.path.join(os.path.expanduser("~"), "Downloads")
    start_yy = str(start_year)[-2:]
    end_yy = str(end_year)[-2:]
    # ブランド名（(すべて)の場合は全ブランド）
    brand_for_filename = selected_brand if selected_brand != "(すべて)" else "全ブランド"
    if mode == 'amount':
        filename = f"商品別売上集計_金額_{brand_for_filename}_{start_yy}年{start_month}月-{end_yy}年{end_month}月_{db_mode}.xlsx"
    else:
        filename = f"商品別売上集計_{brand_for_filename}_{start_yy}年{start_month}月-{end_yy}年{end_month}月_{db_mode}.xlsx"
    full_path = os.path.join(folder, filename)


    # === 上書き確認を追加 ===
    if os.path.exists(full_path):
        overwrite = messagebox.askyesno("確認", f"{filename} は既に存在します。\n上書きしますか？")
        if not overwrite:
            messagebox.showinfo("キャンセル", "保存をキャンセルしました。")
            conn_prod.close()
            return

    # Excel出力（以降は既存のまま）
    try:
        # 月列ヘッダーを「25/7月」「8月」形式に変換
        def format_month_headers(cols):
            result = []
            prev_yy = None
            for col in cols:
                parts = col.split('/')
                if len(parts) == 2:
                    yy = parts[0]
                    mm = str(int(parts[1]))  # 先頭0を除去: '07' → '7'
                    if yy != prev_yy:
                        result.append(f"{yy}/{mm}月")
                        prev_yy = yy
                    else:
                        result.append(f"{mm}月")
                else:
                    result.append(col)
            return result

        # 月列の名前を変換してからExcel出力
        month_cols_renamed = format_month_headers(month_cols)
        rename_map = dict(zip(month_cols, month_cols_renamed))
        merged = merged.rename(columns=rename_map)
        # total_col（点数合計/金額合計）はそのまま
        merged.to_excel(full_path, index=False)

        # openpyxlで色付け
        from openpyxl import load_workbook
        from openpyxl.styles import PatternFill

        wb = load_workbook(full_path)
        ws = wb.active

        # 色分け用に「革の種類」情報を一時保存
        # 既存
        leather_types = merged["革の種類"] if "革の種類" in merged.columns else None

        # ── 追加：CJ用カテゴリ2の色分け情報を保存 ──
        cat2_types = merged["__cat2_for_color"] if "__cat2_for_color" in merged.columns else None
        # もし削除済みなら、色分け前にleather_types = merged["革の種類"].copy() で保存しておく

        # === ここで不要な列を削除して再出力 ===
        drop_cols = ["カラーNO", "サイズ数計", "革の種類", "__leather_order", "__品番4", "__cat2_for_color"]
        for col in drop_cols:
            if col in merged.columns:
                merged.drop(columns=col, inplace=True)
        merged.to_excel(full_path, index=False)

        # --- 追記: 品番別点数シートを既存ファイルに追記 ---
        try:
            # 品番別シート
            if 'sku_summary' in locals() and sku_summary is not None:
                with pd.ExcelWriter(full_path, engine='openpyxl', mode='a', if_sheet_exists='replace') as writer:
                    sku_summary.to_excel(writer, sheet_name="品番別点数", index=False)
            # 品番×カラー別シート
            if 'sku_color_summary' in locals() and sku_color_summary is not None:
                with pd.ExcelWriter(full_path, engine='openpyxl', mode='a', if_sheet_exists='replace') as writer:
                    sku_color_summary.to_excel(writer, sheet_name="品番別点数_カラー", index=False)
        except Exception as e:
            print(f"品番別点数シート追記エラー: {e}")
            try:
                # フォールバック: 個別に書き込み試行
                if 'sku_summary' in locals() and sku_summary is not None:
                    with pd.ExcelWriter(full_path, engine='openpyxl', mode='a') as writer:
                        sku_summary.to_excel(writer, sheet_name="品番別点数", index=False)
                if 'sku_color_summary' in locals() and sku_color_summary is not None:
                    with pd.ExcelWriter(full_path, engine='openpyxl', mode='a') as writer:
                        sku_color_summary.to_excel(writer, sheet_name="品番別点数_カラー", index=False)
                # どちらも無い場合は空シートを作成しておく
                if (not ('sku_summary' in locals() and sku_summary is not None)) and (not ('sku_color_summary' in locals() and sku_color_summary is not None)):
                    with pd.ExcelWriter(full_path, engine='openpyxl', mode='a') as writer:
                        pd.DataFrame().to_excel(writer, sheet_name="品番別点数", index=False)
            except Exception:
                pass

        # openpyxlで色付け（この時点で「革の種類」列はもう無いので、色分け用データを事前に保存しておく必要あり）
        from openpyxl import load_workbook
        from openpyxl.styles import PatternFill

        wb = load_workbook(full_path)
        ws = wb.active

        # ヘッダー行から「品番CD」の列番号を取得
        header = [cell.value for cell in ws[1]]
        col_idx品番CD = header.index("品番CD") + 1  # openpyxlは1始まり

        # 塗りつぶしスタイル（革の種類ごとに色を指定）
        fill_colors = {
            "BRI": "EBF1DE",           # RGB(235,241,222)
            "VIN BR": "CCC0DA",        # RGB(204,192,218)
            "NATUR": "FDE9D9",         # RGB(253,233,217)
            "VTC CHELSEA": "E6F3F9",   # RGB(230,243,249)
            "VTC BADALASSI": "DDD9C4", # RGB(221,217,196)
            "BADALASSI": "FABF8F",     # RGB(250,191,143)
        }

        # 色分け（leather_typesを使う）
        # 既存の革の種類による色付け
        if leather_types is not None:
            for row in range(2, ws.max_row + 1):
                leather_type = leather_types.iloc[row - 2]
                if leather_type in fill_colors:
                    fill = PatternFill(start_color=fill_colors[leather_type], end_color=fill_colors[leather_type], fill_type="solid")
                    ws.cell(row=row, column=col_idx品番CD).fill = fill

        # ── 追加：商品カテゴリ2による色付け（Crockett&Jones） ──
        if cat2_types is not None:
            cat2_fill_colors = {
                "FRAME限定":   "DCE6F1",  # 薄青
                "コードバン":  "EBF1DE",  # 薄緑
                "ハンドグレード": "FDE9D9",  # 薄オレンジ
            }
            for row in range(2, ws.max_row + 1):
                cat2_val = cat2_types.iloc[row - 2]
                if pd.notna(cat2_val) and cat2_val in cat2_fill_colors:
                    color = cat2_fill_colors[cat2_val]
                    fill = PatternFill(start_color=color, end_color=color, fill_type="solid")
                    ws.cell(row=row, column=col_idx品番CD).fill = fill

        # === ここからフォント設定追加 ===
        from openpyxl.styles import Font

        header = [cell.value for cell in ws[1]]
        col_idx_map = {name: idx + 1 for idx, name in enumerate(header)}

        # まず全セルのフォントをCalibriに統一
        for row in ws.iter_rows(min_row=1, max_row=ws.max_row, min_col=1, max_col=ws.max_column):
            for cell in row:
                old_font = cell.font
                cell.font = Font(
                    name="Calibri",
                    size=old_font.size if old_font and old_font.size else None,
                    bold=old_font.bold if old_font else False
                )

        # 品番CD・カラー名・金額はフォントサイズ9（Calibri）
        for col_name in ["品番CD", "カラー名", "金額"]:
            if col_name in col_idx_map:
                col_idx = col_idx_map[col_name]
                for row in range(2, ws.max_row + 1):
                    ws.cell(row=row, column=col_idx).font = Font(name="Calibri", size=9)

        # 商品名・点数はBOLD（Calibri）
        for col_name in ["商品名", "点数"]:
            if col_name in col_idx_map:
                col_idx = col_idx_map[col_name]
                for row in range(1, ws.max_row + 1):
                    old_font = ws.cell(row=row, column=col_idx).font
                    ws.cell(row=row, column=col_idx).font = Font(
                        name="Calibri",
                        size=old_font.size if old_font and old_font.size else None,
                        bold=True
                    )
        # === ここまで追加 ===

        # === ここから罫線追加 ===
        from openpyxl.styles import Border, Side

        thin = Side(border_style="thin", color="000000")

        # 「品番CD」列のインデックスを取得
        header = [cell.value for cell in ws[1]]
        try:
            col_idx品番CD = header.index("品番CD") + 1  # openpyxlは1始まり
        except ValueError:
            col_idx品番CD = 1  # デフォルトで1列目

        # 2行目以降、「品番CD」がNaNまたは直前行と異なる場合、その行全体に上罫線
        prev_value = ws.cell(row=1, column=col_idx品番CD).value
        for row in range(2, ws.max_row + 1):
            curr_value = ws.cell(row=row, column=col_idx品番CD).value
            if (prev_value is None and curr_value is not None) or \
               (prev_value is not None and curr_value is not None and prev_value != curr_value):
                # その行全体に上罫線
                for col in range(1, ws.max_column + 1):
                    old_border = ws.cell(row=row, column=col).border
                    ws.cell(row=row, column=col).border = Border(
                        left=thin,
                        right=thin,
                        top=thin,
                        bottom=old_border.bottom,
                    )
            else:
                # それ以外の行も左右罫線は必ず引く
                for col in range(1, ws.max_column + 1):
                    old_border = ws.cell(row=row, column=col).border
                    ws.cell(row=row, column=col).border = Border(
                        left=thin,
                        right=thin,
                        top=old_border.top,
                        bottom=old_border.bottom,
                    )
            prev_value = curr_value

        # 最終行の下罫線を追加
        for col in range(1, ws.max_column + 1):
            old_border = ws.cell(row=ws.max_row, column=col).border
            ws.cell(row=ws.max_row, column=col).border = Border(
                left=old_border.left if old_border.left else thin,
                right=old_border.right if old_border.right else thin,
                top=old_border.top,
                bottom=thin,
            )
        # === 5列目以降に合計行を追加 ===
        from openpyxl.styles import Font, Border, Side

        thin = Side(border_style="thin", color="000000")

        # 合計行の行番号
        sum_row = ws.max_row + 1

        # 1列目に「合計」ラベルを入れる
        ws.cell(row=sum_row, column=1).value = "合計"
        ws.cell(row=sum_row, column=1).font = Font(name="Calibri", bold=True)

        # 5列目以降で値がある列だけ合計を計算
        for col in range(5, ws.max_column + 1):
            col_values = []
            for row in range(2, ws.max_row):  # ヘッダーと合計行自身を除く
                cell_val = ws.cell(row=row, column=col).value
                if cell_val is not None and isinstance(cell_val, (int, float)):
                    col_values.append(cell_val)
            if col_values:
                ws.cell(row=sum_row, column=col).value = sum(col_values)
                ws.cell(row=sum_row, column=col).font = Font(name="Calibri", bold=True)
                ws.cell(row=sum_row, column=col).border = Border(
                    top=thin, left=thin, right=thin, bottom=thin
                )

        # 合計行の1〜4列目にも罫線
        for col in range(1, 5):
            ws.cell(row=sum_row, column=col).border = Border(
                top=thin, left=thin, right=thin, bottom=thin
            )

        # 1行目のフォントをBIZ UDPゴシック・サイズ9に上書き
        for col in range(1, ws.max_column + 1):
            ws.cell(row=1, column=col).font = Font(name="BIZ UDPゴシック", size=9)
        # === ここまで ===

        wb.save(full_path)

        messagebox.showinfo("完了", f"✅ 商品別売上集計を出力しました：\n{full_path}")
    except Exception as e:
        messagebox.showerror("エラー", f"Excel出力エラー: {e}")

    conn_prod.close()

# === 店舗別売上集計ダウンロード（期間指定・月ごとブランドごと集計） ===
def download_sales_summaryall():
    
    # 年月・品番範囲の取得
    start_year = int(start_year_var.get())
    start_month = int(start_month_var.get())
    end_year = int(end_year_var.get())
    end_month = int(end_month_var.get())
    start_key = f"{start_year:04d}{start_month:02d}"
    end_key = f"{end_year:04d}{end_month:02d}"

    if not start_key or not end_key:
        messagebox.showerror("エラー", "開始年月・終了年月を入力してください")
        return
    
    # ダウンロードフォルダのパスを取得
    downloads_path = os.path.expanduser("~/Downloads")
    # ファイル名に開始年月・終了年月を付与
    output_filename = f"ブランド別_売上点数金額集計_{start_key}_{end_key}.xlsx"
    output_filepath = os.path.join(downloads_path, output_filename)

    writer = pd.ExcelWriter(output_filepath, engine="openpyxl")
    # --- FRAME, PYRENEXJP ---
    try:
        conn = sqlite3.connect(get_db_path("frame.db"))
        df_orders = pd.read_sql('SELECT * FROM orders', conn)
        conn.close()
        if "年" in df_orders.columns and "月" in df_orders.columns:
            df_orders["年月"] = df_orders["年"].astype(str).str.zfill(4) + df_orders["月"].astype(str).str.zfill(2)
            df_orders = df_orders[(df_orders["年月"].astype(str) >= start_key) & (df_orders["年月"].astype(str) <= end_key)]
        if "ブランド" in df_orders.columns and "点数" in df_orders.columns and "税抜金額" in df_orders.columns and "店舗区分" in df_orders.columns:
            df_orders["税抜金額"] = pd.to_numeric(df_orders["税抜金額"], errors="coerce").fillna(0)
            df_orders["点数"] = pd.to_numeric(df_orders["点数"], errors="coerce").fillna(0)
            # FRAME と FRAME楽天 を別々に出力
            df_frame_main = df_orders[df_orders["店舗区分"] == "FRAME"]
            if not df_frame_main.empty:
                summary_frame_main = df_frame_main.groupby(["年月", "ブランド"]).agg({"点数": "sum", "税抜金額": "sum"}).reset_index()
                summary_frame_main.to_excel(writer, sheet_name="FRAME", index=False)
            else:
                pd.DataFrame().to_excel(writer, sheet_name="FRAME")

            df_frame_rakuten = df_orders[df_orders["店舗区分"] == "FRAME楽天"]
            if not df_frame_rakuten.empty:
                summary_frame_rakuten = df_frame_rakuten.groupby(["年月", "ブランド"]).agg({"点数": "sum", "税抜金額": "sum"}).reset_index()
                summary_frame_rakuten.to_excel(writer, sheet_name="FRAME楽天", index=False)
            else:
                pd.DataFrame().to_excel(writer, sheet_name="FRAME楽天")

            # --- FRAME と FRAME楽天 の月ごとの比較シート ---
            try:
                # 月次集計（ブランド合算の月次合計）
                df_frame_main_month = df_frame_main.groupby(["年月"]).agg({"点数": "sum", "税抜金額": "sum"}).reset_index() if not df_frame_main.empty else pd.DataFrame(columns=["年月", "点数", "税抜金額"]) 
                df_frame_rakuten_month = df_frame_rakuten.groupby(["年月"]).agg({"点数": "sum", "税抜金額": "sum"}).reset_index() if not df_frame_rakuten.empty else pd.DataFrame(columns=["年月", "点数", "税抜金額"]) 
                # 列名をわかりやすくする
                df_frame_main_month = df_frame_main_month.rename(columns={"点数": "点数_FRAME", "税抜金額": "税抜金額_FRAME"})
                df_frame_rakuten_month = df_frame_rakuten_month.rename(columns={"点数": "点数_FRAME楽天", "税抜金額": "税抜金額_FRAME楽天"})
                # マージして差分を計算
                df_cmp = pd.merge(df_frame_main_month, df_frame_rakuten_month, on="年月", how="outer").fillna(0)
                df_cmp["点数差(FRAME-FRAME楽天)"] = df_cmp["点数_FRAME"] - df_cmp["点数_FRAME楽天"]
                df_cmp["金額差(FRAME-FRAME楽天)"] = df_cmp["税抜金額_FRAME"] - df_cmp["税抜金額_FRAME楽天"]
                # 年月でソート
                if "年月" in df_cmp.columns:
                    df_cmp = df_cmp.sort_values(by="年月").reset_index(drop=True)
                df_cmp.to_excel(writer, sheet_name="FRAME比較", index=False)
            except Exception as _e:
                # 比較作成で失敗しても他の出力に影響させない
                print(f"FRAME比較作成エラー: {_e}")
            # --- FRAME と FRAME楽天 のブランド別比較シート ---
            try:
                # ブランド・月ごとの集計（両者）
                df_frame_main_brand = df_frame_main.groupby(["年月", "ブランド"]).agg({"点数": "sum", "税抜金額": "sum"}).reset_index() if not df_frame_main.empty else pd.DataFrame(columns=["年月", "ブランド", "点数", "税抜金額"]) 
                df_frame_rakuten_brand = df_frame_rakuten.groupby(["年月", "ブランド"]).agg({"点数": "sum", "税抜金額": "sum"}).reset_index() if not df_frame_rakuten.empty else pd.DataFrame(columns=["年月", "ブランド", "点数", "税抜金額"]) 
                # 列名変更
                df_frame_main_brand = df_frame_main_brand.rename(columns={"点数": "点数_FRAME", "税抜金額": "税抜金額_FRAME"})
                df_frame_rakuten_brand = df_frame_rakuten_brand.rename(columns={"点数": "点数_FRAME楽天", "税抜金額": "税抜金額_FRAME楽天"})
                # マージ（年月・ブランドでマッチング）
                df_brand_cmp = pd.merge(df_frame_main_brand, df_frame_rakuten_brand, on=["年月", "ブランド"], how="outer").fillna(0)
                # 差分・割合
                df_brand_cmp["点数差(FRAME-FRAME楽天)"] = df_brand_cmp["点数_FRAME"] - df_brand_cmp["点数_FRAME楽天"]
                df_brand_cmp["金額差(FRAME-FRAME楽天)"] = df_brand_cmp["税抜金額_FRAME"] - df_brand_cmp["税抜金額_FRAME楽天"]
                # パーセンテージ（FRAME楽天が0のときはNaN避け）
                df_brand_cmp["点数差割合(FRAME/FRAME楽天)"] = df_brand_cmp.apply(lambda r: (r["点数_FRAME"] / r["点数_FRAME楽天"] - 1) if r["点数_FRAME楽天"] != 0 else None, axis=1)
                df_brand_cmp["金額差割合(FRAME/FRAME楽天)"] = df_brand_cmp.apply(lambda r: (r["税抜金額_FRAME"] / r["税抜金額_FRAME楽天"] - 1) if r["税抜金額_FRAME楽天"] != 0 else None, axis=1)
                # ソート
                if "年月" in df_brand_cmp.columns:
                    df_brand_cmp = df_brand_cmp.sort_values(by=["年月", "ブランド"]).reset_index(drop=True)
                # ブランド別の合計行を追加
                brand_subtotal = df_brand_cmp.groupby("ブランド").agg({
                    "点数_FRAME": "sum",
                    "税抜金額_FRAME": "sum",
                    "点数_FRAME楽天": "sum",
                    "税抜金額_FRAME楽天": "sum",
                    "点数差(FRAME-FRAME楽天)": "sum",
                    "金額差(FRAME-FRAME楽天)": "sum"
                }).reset_index()
                brand_subtotal.insert(0, "年月", "小計")
                # 割合を再計算
                brand_subtotal["点数差割合(FRAME/FRAME楽天)"] = brand_subtotal.apply(lambda r: (r["点数_FRAME"] / r["点数_FRAME楽天"] - 1) if r["点数_FRAME楽天"] != 0 else None, axis=1)
                brand_subtotal["金額差割合(FRAME/FRAME楽天)"] = brand_subtotal.apply(lambda r: (r["税抜金額_FRAME"] / r["税抜金額_FRAME楽天"] - 1) if r["税抜金額_FRAME楽天"] != 0 else None, axis=1)
                # 全体合計
                grand_total = pd.DataFrame({
                    "年月": ["合計"],
                    "ブランド": [""],
                    "点数_FRAME": [brand_subtotal["点数_FRAME"].sum()],
                    "税抜金額_FRAME": [brand_subtotal["税抜金額_FRAME"].sum()],
                    "点数_FRAME楽天": [brand_subtotal["点数_FRAME楽天"].sum()],
                    "税抜金額_FRAME楽天": [brand_subtotal["税抜金額_FRAME楽天"].sum()],
                    "点数差(FRAME-FRAME楽天)": [brand_subtotal["点数差(FRAME-FRAME楽天)"].sum()],
                    "金額差(FRAME-FRAME楽天)": [brand_subtotal["金額差(FRAME-FRAME楽天)"].sum()],
                    "点数差割合(FRAME/FRAME楽天)": [(brand_subtotal["点数_FRAME"].sum() / brand_subtotal["点数_FRAME楽天"].sum() - 1) if brand_subtotal["点数_FRAME楽天"].sum() != 0 else None],
                    "金額差割合(FRAME/FRAME楽天)": [(brand_subtotal["税抜金額_FRAME"].sum() / brand_subtotal["税抜金額_FRAME楽天"].sum() - 1) if brand_subtotal["税抜金額_FRAME楽天"].sum() != 0 else None]
                })
                # 元データ + 小計 + 合計で新しいDataFrame
                df_brand_cmp_with_total = pd.concat([df_brand_cmp, brand_subtotal, grand_total], ignore_index=True)
                df_brand_cmp_with_total.to_excel(writer, sheet_name="FRAME_ブランド比較", index=False)
            except Exception as _e:
                print(f"FRAMEブランド比較作成エラー: {_e}")
            # PYRENEXJP
            df_pyrenex = df_orders[df_orders["店舗区分"] == "PYRENEXJP"]
            if not df_pyrenex.empty:
                summary_pyrenex = df_pyrenex.groupby(["年月", "ブランド"]).agg({"点数": "sum", "税抜金額": "sum"}).reset_index()
                summary_pyrenex.to_excel(writer, sheet_name="PYRENEXJP", index=False)
            else:
                pd.DataFrame().to_excel(writer, sheet_name="PYRENEXJP")
        else:
            pd.DataFrame().to_excel(writer, sheet_name="FRAME")
            pd.DataFrame().to_excel(writer, sheet_name="PYRENEXJP")
    except Exception as e:
        print(f"ordersテーブル 読込エラー: {e}")
        pd.DataFrame().to_excel(writer, sheet_name="FRAME")
        pd.DataFrame().to_excel(writer, sheet_name="PYRENEXJP")

    # --- FRAME福岡 ---
    try:
        conn = sqlite3.connect(get_db_path("store.db"))
        df_fukuoka = pd.read_sql('SELECT * FROM orders', conn)
        conn.close()
        if "年" in df_fukuoka.columns and "月" in df_fukuoka.columns:
            df_fukuoka["年月"] = df_fukuoka["年"].astype(str).str.zfill(4) + df_fukuoka["月"].astype(str).str.zfill(2)
            df_fukuoka = df_fukuoka[(df_fukuoka["年月"].astype(str) >= start_key) & (df_fukuoka["年月"].astype(str) <= end_key)]
        if "ブランド" in df_fukuoka.columns and "点数" in df_fukuoka.columns and "税抜金額" in df_fukuoka.columns:
            df_fukuoka["税抜金額"] = pd.to_numeric(df_fukuoka["税抜金額"], errors="coerce").fillna(0)
            df_fukuoka["点数"] = pd.to_numeric(df_fukuoka["点数"], errors="coerce").fillna(0)
            summary_fukuoka = df_fukuoka.groupby(["年月", "ブランド"]).agg({"点数": "sum", "税抜金額": "sum"}).reset_index()
            summary_fukuoka.to_excel(writer, sheet_name="FRAME福岡", index=False)
        else:
            pd.DataFrame().to_excel(writer, sheet_name="FRAME福岡")
    except Exception as e:
        print(f"FRAME福岡 読込エラー: {e}")
        pd.DataFrame().to_excel(writer, sheet_name="FRAME福岡")

    # --- FRAME青山 ---
    try:
        conn = sqlite3.connect(get_db_path("store.db"))
        df_aoyama = pd.read_sql('SELECT * FROM aoyama_orders', conn)
        conn.close()
        if "年" in df_aoyama.columns and "月" in df_aoyama.columns:
            df_aoyama["年月"] = df_aoyama["年"].astype(str).str.zfill(4) + df_aoyama["月"].astype(str).str.zfill(2)
            df_aoyama = df_aoyama[(df_aoyama["年月"].astype(str) >= start_key) & (df_aoyama["年月"].astype(str) <= end_key)]
        if "ブランド" in df_aoyama.columns and "点数" in df_aoyama.columns and "税抜金額" in df_aoyama.columns:
            df_aoyama["税抜金額"] = pd.to_numeric(df_aoyama["税抜金額"], errors="coerce").fillna(0)
            df_aoyama["点数"] = pd.to_numeric(df_aoyama["点数"], errors="coerce").fillna(0)
            summary_aoyama = df_aoyama.groupby(["年月", "ブランド"]).agg({"点数": "sum", "税抜金額": "sum"}).reset_index()
            summary_aoyama.to_excel(writer, sheet_name="FRAME青山", index=False)
        else:
            pd.DataFrame().to_excel(writer, sheet_name="FRAME青山")
    except Exception as e:
        print(f"FRAME青山 読込エラー: {e}")
        pd.DataFrame().to_excel(writer, sheet_name="FRAME青山")


    # --- 商品カテゴリ別集計 ---
    import traceback
    try:
        conn_prod = sqlite3.connect(get_db_path("product.db"))
        df_prod = pd.read_sql("SELECT * FROM products", conn_prod)
        conn_prod.close()

        def load_orders(db_path, table):
            conn = sqlite3.connect(db_path)
            df = pd.read_sql(f"SELECT * FROM {table}", conn)
            conn.close()
            if "年" in df.columns and "月" in df.columns:
                df["年月"] = df["年"].astype(str).str.zfill(4) + df["月"].astype(str).str.zfill(2)
                df = df[
                    (df["年月"].astype(str) >= start_key) &
                    (df["年月"].astype(str) <= end_key)
                ]
            if "点数" in df.columns:
                df["点数"] = pd.to_numeric(df["点数"], errors="coerce").fillna(0)
            if "税抜金額" in df.columns:
                df["税抜金額"] = pd.to_numeric(df["税抜金額"], errors="coerce").fillna(0)
            return df

        def make_cat_summary(df_orders):
            """ordersにカテゴリをJOINして集計する"""
            df_orders = df_orders.copy()
            df_orders["品番"] = df_orders["品番"].astype(str).str.zfill(12)
            df_orders["品番上8桁"] = df_orders["品番"].str[:8]
            df_prod_work = df_prod.copy()
            df_prod_work["品番CD"] = df_prod_work["品番CD"].astype(str).str.zfill(8)
            df_prod_work = df_prod_work.drop_duplicates(subset=["品番CD"])

            df_merge = pd.merge(
                df_orders,
                df_prod_work[["品番CD", "ブランド", "商品カテゴリ"]],
                left_on="品番上8桁",
                right_on="品番CD",
                how="left",
                suffixes=("", "_prod")
            )
            if "ブランド_prod" in df_merge.columns:
                df_merge["ブランド"] = df_merge["ブランド_prod"]
            df_merge["商品カテゴリ"] = df_merge["商品カテゴリ"].fillna("未分類")
            df_merge["点数"]     = pd.to_numeric(df_merge["点数"],     errors="coerce").fillna(0).astype(int)
            df_merge["税抜金額"] = pd.to_numeric(df_merge["税抜金額"], errors="coerce").fillna(0)

            summary = (
                df_merge.groupby(["年月", "ブランド", "商品カテゴリ"], as_index=False)
                        .agg({"点数": "sum", "税抜金額": "sum"})
                        .sort_values(["年月", "ブランド", "商品カテゴリ"])
            )
            return summary

        def insert_blank_rows_cat(df):
            """年月が変わるタイミングに空行を挿入して返す"""
            rows = []
            prev_ym = None
            for _, row in df.iterrows():
                if prev_ym is not None and row["年月"] != prev_ym:
                    rows.append(pd.Series(dtype=object))
                rows.append(row)
                prev_ym = row["年月"]
            return pd.DataFrame(rows).reset_index(drop=True)

        # ── 商品カテゴリ別（福岡）: frame.db/orders + store.db/orders ──
        df_fuk = pd.concat([
            load_orders(get_db_path("frame.db"), "orders"),
            load_orders(get_db_path("store.db"),  "orders"),
        ], ignore_index=True)
        summary_cat_fuk = make_cat_summary(df_fuk)
        if summary_cat_fuk.empty:
            pd.DataFrame().to_excel(writer, sheet_name="商品カテゴリ別（福岡）", index=False)
        else:
            insert_blank_rows_cat(summary_cat_fuk).to_excel(
                writer, sheet_name="商品カテゴリ別（福岡）", index=False
            )

        # ── 商品カテゴリ別（青山）: store.db/aoyama_orders ──
        df_aoyama = load_orders(get_db_path("store.db"), "aoyama_orders")
        summary_cat_aoyama = make_cat_summary(df_aoyama)
        if summary_cat_aoyama.empty:
            pd.DataFrame().to_excel(writer, sheet_name="商品カテゴリ別（青山）", index=False)
        else:
            insert_blank_rows_cat(summary_cat_aoyama).to_excel(
                writer, sheet_name="商品カテゴリ別（青山）", index=False
            )

        # 未分類のみ抽出してCSV出力
        df_all_orders = pd.concat([df_fuk, df_aoyama], ignore_index=True)
        df_all_orders["品番上8桁"] = df_all_orders["品番"].astype(str).str.zfill(12).str[:8]
        df_prod_work2 = df_prod.copy()
        df_prod_work2["品番CD"] = df_prod_work2["品番CD"].astype(str).str.zfill(8)
        df_prod_work2 = df_prod_work2.drop_duplicates(subset=["品番CD"])
        df_merge_all = pd.merge(
            df_all_orders,
            df_prod_work2[["品番CD", "商品カテゴリ"]],
            left_on="品番上8桁",
            right_on="品番CD",
            how="left"
        )
        df_mibunrui = df_merge_all[df_merge_all["商品カテゴリ"].isna() | (df_merge_all["商品カテゴリ"] == "未分類")]
        if not df_mibunrui.empty:
            mibunrui_path = os.path.join(downloads_path, f"未分類商品一覧_{start_key}_{end_key}.xlsx")
            df_mibunrui.to_excel(mibunrui_path, index=False)

    except Exception as e:
        print(f"商品カテゴリ別集計エラー: {e}")
        traceback.print_exc()


    # --- 商品カテゴリ別2集計（Crockett&Jones / 商品カテゴリ2） ---
    try:
        conn_prod2 = sqlite3.connect(get_db_path("product.db"))
        df_prod2 = pd.read_sql("SELECT 品番CD, ブランド, 商品カテゴリ, 商品カテゴリ2 FROM products", conn_prod2)
        conn_prod2.close()
       
        # 変更後：Crockett&Jones全件対象、NaN・空欄は「ストック」に統一
        exclude_categories = ["靴メンテナンス品", "ベルト"]
        df_cj = df_prod2[
            (df_prod2["ブランド"] == "Crockett&Jones") &
            (~df_prod2["商品カテゴリ"].isin(exclude_categories))
        ].copy()
        df_cj["品番CD"] = df_cj["品番CD"].astype(str).str.zfill(8)
        df_cj["商品カテゴリ2"] = (
            df_cj["商品カテゴリ2"]
            .fillna("ストック")
            .replace("", "ストック")
        )
        df_cj = df_cj.drop_duplicates(subset=["品番CD"])

        def load_and_filter(db_path, table):
            """DBからordersを読んで年月フィルタをかけて返す"""
            conn = sqlite3.connect(db_path)
            df = pd.read_sql(f"SELECT * FROM {table}", conn)
            conn.close()
            if "年" in df.columns and "月" in df.columns:
                df["年月"] = df["年"].astype(str).str.zfill(4) + df["月"].astype(str).str.zfill(2)
                df = df[
                    (df["年月"].astype(str) >= start_key) &
                    (df["年月"].astype(str) <= end_key)
                ]
            df["点数"]    = pd.to_numeric(df.get("点数",    0), errors="coerce").fillna(0)
            df["税抜金額"] = pd.to_numeric(df.get("税抜金額", 0), errors="coerce").fillna(0)
            df["品番上8桁"] = df["品番"].astype(str).str.zfill(12).str[:8]
            return df

        def make_cat2_summary(df_orders):
            """ordersにカテゴリ2をJOINして集計する"""
            df_m = pd.merge(
                df_orders,
                df_cj[["品番CD", "ブランド", "商品カテゴリ2"]],
                left_on="品番上8桁",
                right_on="品番CD",
                how="inner",          # CJ以外は不要なのでinner
                suffixes=("", "_prod")
            )
            # ブランド列はproduct側を優先（ordersにブランド列がない場合の保険）
            if "ブランド_prod" in df_m.columns:
                df_m["ブランド"] = df_m["ブランド_prod"]

            summary = (
                df_m.groupby(["年月", "ブランド", "商品カテゴリ2"], as_index=False)
                    .agg({"点数": "sum", "税抜金額": "sum"})
                    .sort_values(["年月", "商品カテゴリ2"])
            )
            return summary

        def insert_blank_rows(df):
            """年月が変わるタイミングに空行を挿入して返す"""
            rows = []
            prev_ym = None
            for _, row in df.iterrows():
                if prev_ym is not None and row["年月"] != prev_ym:
                    rows.append(pd.Series(dtype=object))  # 空行
                rows.append(row)
                prev_ym = row["年月"]
            return pd.DataFrame(rows).reset_index(drop=True)


        # ── シート1: 商品カテゴリ別2（福岡） ──
        # frame.db/orders ＋ store.db/orders
        df_fuk_src = pd.concat([
            load_and_filter(get_db_path("frame.db"),   "orders"),
            load_and_filter(get_db_path("store.db"),   "orders"),
        ], ignore_index=True)




        debug_folder = os.path.join(os.path.expanduser("~"), "Downloads")
        df_fuk_debug = pd.merge(
            df_fuk_src,
            df_cj[["品番CD", "ブランド", "商品カテゴリ2"]],
            left_on="品番上8桁",
            right_on="品番CD",
            how="inner",
            suffixes=("", "_prod")
        )
        if "ブランド_prod" in df_fuk_debug.columns:
            df_fuk_debug["ブランド"] = df_fuk_debug["ブランド_prod"]
        df_fuk_debug["商品カテゴリ2"] = (
            df_fuk_debug["商品カテゴリ2"].fillna("ストック").replace("", "ストック")
        )
        df_fuk_debug.to_csv(
            os.path.join(debug_folder, "debug_fukuoka_merged.csv"),
            index=False, encoding="utf-8-sig"
        )



        summary_fuk = make_cat2_summary(df_fuk_src)
        if summary_fuk.empty:
            pd.DataFrame().to_excel(writer, sheet_name="商品カテゴリ別2（福岡）", index=False)
        else:
            insert_blank_rows(summary_fuk).to_excel(
                writer, sheet_name="商品カテゴリ別2（福岡）", index=False
            )

        # シート2: 商品カテゴリ別2（青山）
        df_aoyama_src = load_and_filter(get_db_path("store.db"), "aoyama_orders")


        # ── デバッグ：マージ前のデータ確認 ──
        summary_aoyama = make_cat2_summary(df_aoyama_src)
        if summary_aoyama.empty:
            pd.DataFrame().to_excel(writer, sheet_name="商品カテゴリ別2（青山）", index=False)
        else:
            insert_blank_rows(summary_aoyama).to_excel(
                writer, sheet_name="商品カテゴリ別2（青山）", index=False
            )

    except Exception as e:
        print(f"商品カテゴリ別2集計エラー: {e}")
        traceback.print_exc()

    writer.close()
    messagebox.showinfo("完了", f"{output_filename} をダウンロードフォルダに出力しました")


def open_upload_window():
    upload_window = tk.Toplevel()
    upload_window.title("アップロードメニュー")
    upload_window.geometry("400x600")

    tk.Label(upload_window, text="WEB用のExcelファイルを選択してアップロード", font=("Arial", 10)).pack(pady=5)
    tk.Button(upload_window, text="ファイルをアップロード", command=upload_files).pack(pady=10)

    tk.Label(upload_window, text="店舗用CSVファイルを選択してアップロード", font=("Arial", 10)).pack(pady=5)
    tk.Label(upload_window, text="（ファイルの店舗名から自動判定します）", font=("Arial", 8, "italic")).pack(pady=2)

    tk.Button(upload_window, text="ファイルをアップロード",
              command=upload_aoyama_files).pack(pady=10)

    tk.Label(upload_window, text="【商品マスタ管理】", font=("Arial", 10, "bold")).pack(pady=10)
    tk.Button(upload_window, text="商品マスタExcel取込", command=upload_product_excel).pack(pady=5)
    tk.Button(upload_window, text="商品マスタ金額CSV取込", command=upload_price_csv).pack(pady=5)
    tk.Button(upload_window, text="PYRENEXJPカテゴリCSV取込", command=upload_category).pack(pady=5)

    # 閉じるボタン
    tk.Button(upload_window, text="閉じる", command=upload_window.destroy).pack(pady=20)

# 統合GUI
window = tk.Tk()
window.title("売上データ処理システム")
window.geometry("400x800")

tk.Button(window, text="アップロード", command=open_upload_window).pack(pady=20)

tk.Label(window, text="指定したデータをExcelで出力", font=("Arial", 10)).pack(pady=10)

from datetime import datetime
current_year = datetime.now().year
current_month = datetime.now().month
years = list(range(2015, current_year + 1))
months = list(range(1, 13))
start_year_var = tk.StringVar(value=str(current_year))
start_month_var = tk.StringVar(value=str(current_month - 1))
end_year_var = tk.StringVar(value=str(current_year))
end_month_var = tk.StringVar(value=str(current_month - 1))

tk.Label(window, text="開始 年月").pack()
frame1 = tk.Frame(window)
frame1.pack()
ttk.Combobox(frame1, textvariable=start_year_var, values=years, width=6).pack(side="left")
ttk.Combobox(frame1, textvariable=start_month_var, values=months, width=4).pack(side="left")

tk.Label(window, text="終了 年月").pack()
frame2 = tk.Frame(window)
frame2.pack()
ttk.Combobox(frame2, textvariable=end_year_var, values=years, width=6).pack(side="left")
ttk.Combobox(frame2, textvariable=end_month_var, values=months, width=4).pack(side="left")

# "品番" 範囲指定用テキストボックス
# tk.Label(window, text="③ 品番を指定（範囲指定: 12桁）").pack(pady=10)
# frame3 = tk.Frame(window)
# frame3.pack()
# tk.Label(frame3, text="開始品番:").pack(side="left")
# start_product_code_var = tk.StringVar()
# tk.Entry(frame3, textvariable=start_product_code_var, width=15).pack(side="left")
# tk.Label(frame3, text="終了品番:").pack(side="left")
# end_product_code_var = tk.StringVar()
# tk.Entry(frame3, textvariable=end_product_code_var, width=15).pack(side="left")

# tk.Button(window, text="Excelファイルに出力", command=lambda: export_data(start_product_code_var.get(), end_product_code_var.get())).pack(pady=20)

# === ラジオボタン追加 ===
# 変更前の3行（db_select_var〜ALLのRadiobutton）をすべて以下で置き換え

db_select_var = tk.StringVar(value="選択")  # デフォルトは「選択」
radio_frame = tk.Frame(window)
radio_frame.pack(pady=5)
tk.Radiobutton(radio_frame, text="選択", variable=db_select_var, value="選択").pack(side="left", padx=10)
tk.Radiobutton(radio_frame, text="WEB",  variable=db_select_var, value="WEB" ).pack(side="left", padx=10)

# ── チェックボックス（選択モード時に表示）──
# ── 常に同じ位置に置く固定コンテナ ──
toggle_container = tk.Frame(window)
toggle_container.pack(pady=5)

# ── 「選択」モード用チェックボックス ──
check_frame_widget = tk.Frame(toggle_container)
check_fukuoka_var        = tk.BooleanVar(value=True)
check_frame_ec_var       = tk.BooleanVar(value=True)
check_frame_rakuten_var  = tk.BooleanVar(value=True)
check_pyrenex_ec_var     = tk.BooleanVar(value=True)
check_aoyama_var         = tk.BooleanVar(value=True)
check_ginza_var          = tk.BooleanVar(value=True)  # ← 追加
check_marunouchi_var     = tk.BooleanVar(value=True)  # ← 追加

tk.Checkbutton(check_frame_widget, text="FRAME福岡",      variable=check_fukuoka_var     ).pack(anchor="w", padx=20)
tk.Checkbutton(check_frame_widget, text="FRAME EC",       variable=check_frame_ec_var    ).pack(anchor="w", padx=20)
tk.Checkbutton(check_frame_widget, text="FRAME 楽天",     variable=check_frame_rakuten_var).pack(anchor="w", padx=20)
tk.Checkbutton(check_frame_widget, text="PYRENEX EC",     variable=check_pyrenex_ec_var  ).pack(anchor="w", padx=20)
tk.Checkbutton(check_frame_widget, text="FRAME青山",      variable=check_aoyama_var      ).pack(anchor="w", padx=20)
tk.Checkbutton(check_frame_widget, text="PYRENEX 銀座",   variable=check_ginza_var       ).pack(anchor="w", padx=20)  # ← 追加
tk.Checkbutton(check_frame_widget, text="PYRENEX 丸の内", variable=check_marunouchi_var  ).pack(anchor="w", padx=20)  # ← 追加

# ── 「WEB」モード用フィルター ──
filter_frame = tk.Frame(toggle_container)

filter_age_var = tk.StringVar(value="ALL")
tk.Label(filter_frame, text="年齢").grid(row=0, column=0, sticky="w", padx=5, pady=5)
age_combo = ttk.Combobox(filter_frame, textvariable=filter_age_var,
    values=["ALL","10代以下","20代","30代","40代","50代","60代以上"], width=10, state="readonly")
age_combo.grid(row=0, column=1, sticky="w")

filter_gender_var = tk.StringVar(value="ALL")
tk.Label(filter_frame, text="性別").grid(row=1, column=0, sticky="w", padx=5, pady=5)
gender_combo = ttk.Combobox(filter_frame, textvariable=filter_gender_var,
    values=["ALL","男性","女性"], width=10, state="readonly")
gender_combo.grid(row=1, column=1, sticky="w")

filter_region_var = tk.StringVar(value="ALL")
tk.Label(filter_frame, text="居住地").grid(row=2, column=0, sticky="w", padx=5, pady=5)
region_combo = ttk.Combobox(filter_frame, textvariable=filter_region_var,
    values=["ALL","北海道地方","東北地方","関東地方","中部地方","近畿地方","中国地方","四国地方","九州地方"],
    width=12, state="readonly")
region_combo.grid(row=2, column=1, sticky="w")

filter_rakuten_var = tk.StringVar(value="ALL")
tk.Label(filter_frame, text="店舗区分").grid(row=3, column=0, sticky="w", padx=5, pady=5)
rakuten_combo = ttk.Combobox(filter_frame, textvariable=filter_rakuten_var,
    values=["ALL","楽天","自社"], width=10, state="readonly")
rakuten_combo.grid(row=3, column=1, sticky="w")

filter_gift_var = tk.StringVar(value="ALL")
tk.Label(filter_frame, text="ギフト").grid(row=4, column=0, sticky="w", padx=5, pady=5)
gift_combo = ttk.Combobox(filter_frame, textvariable=filter_gift_var,
    values=["ALL","あり","なし"], width=10, state="readonly")
gift_combo.grid(row=4, column=1, sticky="w")

# === ブランド選択用Combobox追加 ===
def get_brand_list():
    conn = sqlite3.connect(get_db_path("product.db"))
    try:
        df = pd.read_sql("SELECT DISTINCT ブランド FROM products WHERE ブランド IS NOT NULL AND ブランド != ''", conn)
        brands = sorted(df["ブランド"].dropna().unique().tolist())
        brands.insert(0, "(すべて)")
        return brands
    except Exception as e:
        print(f"ブランド一覧取得エラー: {e}")
        return ["(すべて)"]
    finally:
        conn.close()

brand_list = get_brand_list()
selected_brand_var = tk.StringVar(value=brand_list[0])
tk.Label(window, text="ブランドを選択").pack()
brand_combo = ttk.Combobox(window, textvariable=selected_brand_var, values=brand_list, width=20, state="readonly")
brand_combo.pack(pady=5)


# === WEB時のみ表示するフィルタUI ===
filter_frame = tk.Frame(window)

# 年齢
filter_age_var = tk.StringVar(value="ALL")
tk.Label(filter_frame, text="年齢").grid(row=0, column=0, sticky="w", padx=5, pady=5)
age_options = ["ALL", "10代以下", "20代", "30代", "40代", "50代", "60代以上"]
age_combo = ttk.Combobox(filter_frame, textvariable=filter_age_var, values=age_options, width=10, state="readonly")
age_combo.grid(row=0, column=1, sticky="w")

# 性別
filter_gender_var = tk.StringVar(value="ALL")
tk.Label(filter_frame, text="性別").grid(row=1, column=0, sticky="w", padx=5, pady=5)
gender_options = ["ALL", "男性", "女性"]
gender_combo = ttk.Combobox(filter_frame, textvariable=filter_gender_var, values=gender_options, width=10, state="readonly")
gender_combo.grid(row=1, column=1, sticky="w")

# 居住地
filter_region_var = tk.StringVar(value="ALL")
region_list = [
    "ALL", "北海道地方", "東北地方", "関東地方", "中部地方", "近畿地方", "中国地方", "四国地方", "九州地方"
]
tk.Label(filter_frame, text="居住地").grid(row=2, column=0, sticky="w", padx=5, pady=5)
region_combo = ttk.Combobox(filter_frame, textvariable=filter_region_var, values=region_list, width=12, state="readonly")
region_combo.grid(row=2, column=1, sticky="w")

# 楽天/自社フィルタ
filter_rakuten_var = tk.StringVar(value="ALL")
tk.Label(filter_frame, text="店舗区分").grid(row=3, column=0, sticky="w", padx=5, pady=5)
rakuten_options = ["ALL", "楽天", "自社"]
rakuten_combo = ttk.Combobox(filter_frame, textvariable=filter_rakuten_var, values=rakuten_options, width=10, state="readonly")
rakuten_combo.grid(row=3, column=1, sticky="w")

# ギフト
filter_gift_var = tk.StringVar(value="ALL")
tk.Label(filter_frame, text="ギフト").grid(row=4, column=0, sticky="w", padx=5, pady=5)
gift_options = ["ALL", "あり", "なし"]
gift_combo = ttk.Combobox(filter_frame, textvariable=filter_gift_var, values=gift_options, width=10, state="readonly")
gift_combo.grid(row=4, column=1, sticky="w")

# 初期状態は非表示
def update_filter_frame(*args):
    # どちらも一旦コンテナ内から非表示
    check_frame_widget.pack_forget()
    filter_frame.pack_forget()

    if db_select_var.get() == "選択":
        check_frame_widget.pack(in_=toggle_container)
    elif db_select_var.get() == "WEB":
        filter_frame.pack(in_=toggle_container)

db_select_var.trace_add("write", update_filter_frame)
update_filter_frame()

def download_brand_age_summary():
    # 年月の取得と検証
    start_year = int(start_year_var.get())
    start_month = int(start_month_var.get())
    end_year = int(end_year_var.get())
    end_month = int(end_month_var.get())
    start_key = f"{start_year:04d}{start_month:02d}"
    end_key = f"{end_year:04d}{end_month:02d}"
    if not start_key or not end_key:
        messagebox.showerror("エラー", "開始年月・終了年月を入力してください")
        return

    # 保存先とファイル名
    downloads_path = os.path.expanduser("~/Downloads")
    brand = selected_brand_var.get()
    brand_for_filename = brand if brand != "(すべて)" else "全ブランド"
    filename = f"ブランド別年代別集計_{brand_for_filename}_{start_key}_{end_key}.xlsx"
    full_path = os.path.join(downloads_path, filename)

    # 上書き確認
    if os.path.exists(full_path):
        overwrite = messagebox.askyesno("確認", f"{filename} は既に存在します。\n上書きしますか？")
        if not overwrite:
            return

    # データ読み込み
    try:
        conn = sqlite3.connect(get_db_path("frame.db"))
        df = pd.read_sql('SELECT * FROM orders', conn)
        conn.close()
        # ExcelWriter を作成（複数シート書き込み用）
        writer = pd.ExcelWriter(full_path, engine="openpyxl")
    except Exception as e:
        messagebox.showerror("エラー", f"frame.dbのorders読込エラー: {e}")
        return

    # 年月フィルタ
    if "年" in df.columns and "月" in df.columns:
        df["年月"] = df["年"].astype(str).str.zfill(4) + df["月"].astype(str).str.zfill(2)
        df = df[(df["年月"].astype(str) >= start_key) & (df["年月"].astype(str) <= end_key)]

    required_cols = ["年齢", "ブランド", "受注№", "税抜金額", "点数", "性別"]
    for col in required_cols:
        if col not in df.columns:
            messagebox.showerror("エラー", f"必要な列 '{col}' が orders テーブルに存在しません")
            return

    # 性別正規化
    def normalize_sex(v):
        if pd.isna(v) or str(v).strip() == "":
            return "不明"
        s = str(v).strip().upper()
        if s in ("RM", "M"):
            return "男性"
        if s in ("RL", "L"):
            return "女性"
        return "不明"

    # 年代の正規化（数値を範囲でマップ）
    def normalize_age(v):
        if pd.isna(v) or str(v).strip() == "":
            return "不明"
        s = str(v).strip()
        # 既に『20代』等の表記がある場合はそのまま利用
        if "代" in s:
            return s
        try:
            age = int(float(s))
        except Exception:
            return "不明"
        if age <= 19:
            return "10代"
        if 20 <= age <= 29:
            return "20代"
        if 30 <= age <= 39:
            return "30代"
        if 40 <= age <= 49:
            return "40代"
        if 50 <= age <= 59:
            return "50代"
        if 60 <= age <= 69:
            return "60代"
        return "70代"

    df["性別"] = df["性別"].apply(normalize_sex)
    df["年代"] = df["年齢"].apply(normalize_age)

    # 数値列を数値型に変換（文字列数字を数値にして集計エラーを防ぐ）
    for _col in ['税抜金額', '点数']:
        if _col in df.columns:
            df[_col] = pd.to_numeric(df[_col], errors='coerce').fillna(0)

    # ブランド絞り込み
    if brand != "(すべて)":
        df = df[df["ブランド"] == brand]

    # データがない場合は中止して通知（空のExcelを作らない）
    if df.empty:
        messagebox.showinfo("完了", "指定期間・ブランドに該当するデータがありません（空のファイルは作成しません）")
        return

    # 店舗区分を設定（PYRENEXJP と その他）
    try:
        df['店舗区分'] = df.apply(storejudge, axis=1)
    except Exception:
        df['店舗区分'] = 'FRAME'

    # 月一覧（ソート済み）
    months = sorted(df["年月"].unique())

    # --- 人数ピボット ---
    # 年代順ソート用のキーと性別順
    def decade_key(s):
        if s == "10代":
            return 10
        if s == "10代以下":
            return 9
        if s == "不明":
            return 9999
        if isinstance(s, str) and s.endswith("代"):
            try:
                return int(s[:-1])
            except:
                return 9999
        return 9999
    sex_order = {'男性': 1, '女性': 2, '男女合計': 3, '不明': 4, '': 5}

    # 事前チェック：年代と性別列が存在するか
    if '年代' not in df.columns or '性別' not in df.columns:
        cols = df.columns.tolist()
        messagebox.showerror("エラー", f"集計に必要な列が不足しています: '年代'または'性別' が見つかりません。現在の列: {cols}")
        try:
            writer.close()
        except Exception:
            pass
        return

    try:
        # 人数: 各受注ごとの点数合計の符号を人数に反映（正→+1, 負→-1, 0→0）
        df_order_points = df.groupby(["年月", "年代", "性別", "受注№"])['点数'].sum().reset_index()
        df_order_points['__sign'] = df_order_points['点数'].apply(lambda x: 1 if x > 0 else (-1 if x < 0 else 0))
        df_person = df_order_points.groupby(["年月", "年代", "性別"])['__sign'].sum().reset_index(name='人数')
    except KeyError as e:
        cols = df.columns.tolist()
        messagebox.showerror("エラー", f"集計に必要な列が不足しています: {e}\n現在の列: {cols}")
        try:
            writer.close()
        except Exception:
            pass
        return

    if df_person.empty:
        # skip creating individual 人数 sheet (we will create combined sheets later)
        pass
    else:
        pivot_person = df_person.pivot_table(index=["年代", "性別"], columns='年月', values='人数', fill_value=0)
        # ensure all months present
        for m in months:
            if m not in pivot_person.columns:
                pivot_person[m] = 0
        pivot_person = pivot_person[months]
        # 男女合計（男性+女性）を年代ごとに作成
        rows = []
        for age in sorted(set([r[0] for r in pivot_person.index])):
            try:
                male = pivot_person.loc[(age, '男性')] if (age, '男性') in pivot_person.index else None
                female = pivot_person.loc[(age, '女性')] if (age, '女性') in pivot_person.index else None
            except KeyError:
                male = None
                female = None
            if male is None and female is None:
                continue
            vals = pd.Series(0, index=months)
            if male is not None:
                vals = vals.add(male, fill_value=0)
            if female is not None:
                vals = vals.add(female, fill_value=0)
            rows.append(((age, '男女合計'), vals))
        if rows:
            df_add = pd.DataFrame({idx: vals for idx, vals in rows}).T
            df_add.index = pd.MultiIndex.from_tuples(df_add.index, names=['年代', '性別'])
            pivot_person = pd.concat([pivot_person, df_add])
        # 合計列
        pivot_person['合計'] = pivot_person.sum(axis=1)
        # 合計行（全体）
        total_row = pivot_person.sum(axis=0)
        total_row.name = ("合計", "")
        # append total row
        pivot_person = pd.concat([pivot_person, pd.DataFrame([total_row])])
        # ensure index names exist so reset_index creates '年代' and '性別' columns
        if pivot_person.index.nlevels == 2:
            pivot_person.index.names = ['年代', '性別']
        else:
            pivot_person.index.name = '年代'
        # reset index to columns for Excel
        person_out = pivot_person.reset_index()

        # 事後チェック：年代/性別列存在確認
        if '年代' not in person_out.columns or '性別' not in person_out.columns:
            messagebox.showerror("エラー", f"ピボット後に '年代' または '性別' 列が見つかりません。columns={person_out.columns.tolist()}")
            try:
                writer.close()
            except Exception:
                pass
            return

        person_out['__年代順'] = person_out['年代'].map(decade_key)
        person_out['__性別順'] = person_out['性別'].map(lambda x: sex_order.get(x, 99))
        person_out = person_out.sort_values(by=['__年代順', '__性別順']).drop(columns=['__年代順', '__性別順'])
        # compute final person_out (do not write individual sheet)
        # ensure index names exist so reset_index creates '年代' and '性別' columns
        if pivot_person.index.nlevels == 2:
            pivot_person.index.names = ['年代', '性別']
        else:
            pivot_person.index.name = '年代'
        # append total row
        total_row = pivot_person.sum(axis=0)
        total_row.name = ("合計", "")
        pivot_person = pd.concat([pivot_person, pd.DataFrame([total_row])])
        pivot_person['合計'] = pivot_person[months].sum(axis=1)
        person_out = pivot_person.reset_index()
        # normalize index-name columns if needed
        if '年代' not in person_out.columns or '性別' not in person_out.columns:
            cols = person_out.columns.tolist()
            if 'level_0' in cols and 'level_1' in cols:
                person_out = person_out.rename(columns={'level_0': '年代', 'level_1': '性別'})
            elif len(cols) >= 2 and cols[0] not in months and cols[1] not in months:
                person_out = person_out.rename(columns={cols[0]: '年代', cols[1]: '性別'})
            else:
                messagebox.showerror("エラー", f"ピボット後に '年代' または '性別' 列が見つかりません。columns={cols}")
                try:
                    writer.close()
                except Exception:
                    pass
                return
        person_out['__年代順'] = person_out['年代'].map(decade_key)
        person_out['__性別順'] = person_out['性別'].map(lambda x: sex_order.get(x, 99))
        person_out = person_out.sort_values(by=['__年代順', '__性別順']).drop(columns=['__年代順', '__性別順'])
        # do not write individual 人数 sheet; will create merged sheets later

    # --- 金額ピボット ---
    df_money = df.groupby(["年月", "年代", "性別"]).agg({"税抜金額": "sum", "点数": "sum"}).reset_index()
    if df_money.empty:
        # skip creating individual 金額/点数 sheets (we will create combined sheets later)
        pass
    else:
        # 金額ピボット
        try:
            # 金額・点数を数値に変換しておく
            if '税抜金額' in df_money.columns:
                df_money['税抜金額'] = pd.to_numeric(df_money['税抜金額'], errors='coerce').fillna(0)
            if '点数' in df_money.columns:
                df_money['点数'] = pd.to_numeric(df_money['点数'], errors='coerce').fillna(0)
            pivot_money = df_money.pivot_table(index=["年代", "性別"], columns='年月', values='税抜金額', fill_value=0)
        except Exception as e:
            cols = df_money.columns.tolist()
            dtypes = {c: str(t) for c, t in df_money.dtypes.items()}
            messagebox.showerror("エラー", f"金額ピボット作成時エラー: {e}\n列: {cols}\n型: {dtypes}\n先頭行例: {df_money.head(3).to_dict(orient='records')}")
            try:
                writer.close()
            except Exception:
                pass
            return
        for m in months:
            if m not in pivot_money.columns:
                pivot_money[m] = 0
        pivot_money = pivot_money[months]
        # add 男女合計 rows
        rows = []
        for age in sorted(set([r[0] for r in pivot_money.index])):
            male = pivot_money.loc[(age, '男性')] if (age, '男性') in pivot_money.index else None
            female = pivot_money.loc[(age, '女性')] if (age, '女性') in pivot_money.index else None
            if male is None and female is None:
                continue
            vals = pd.Series(0, index=months)
            if male is not None:
                vals = vals.add(male, fill_value=0)
            if female is not None:
                vals = vals.add(female, fill_value=0)
            rows.append(((age, '男女合計'), vals))
        if rows:
            df_add = pd.DataFrame({idx: vals for idx, vals in rows}).T
            df_add.index = pd.MultiIndex.from_tuples(df_add.index, names=['年代', '性別'])
            pivot_money = pd.concat([pivot_money, df_add])
        pivot_money['合計'] = pivot_money.sum(axis=1)
        total_row_money = pivot_money.sum(axis=0)
        total_row_money.name = ("合計", "")
        pivot_money = pd.concat([pivot_money, pd.DataFrame([total_row_money])])
        # ensure index names exist so reset_index will create '年代'/'性別' columns
        if pivot_money.index.nlevels == 2:
            pivot_money.index.names = ['年代', '性別']
        else:
            pivot_money.index.name = '年代'
        money_out = pivot_money.reset_index()
        # 確認: ピボット後に必要列があるか
        if '年代' not in money_out.columns or '性別' not in money_out.columns:
            messagebox.showerror("エラー", f"ピボット後に '年代' または '性別' 列が見つかりません。columns={money_out.columns.tolist()}")
            try:
                writer.close()
            except Exception:
                pass
            return
        money_out['__年代順'] = money_out['年代'].map(decade_key)
        money_out['__性別順'] = money_out['性別'].map(lambda x: sex_order.get(x, 99))
        money_out = money_out.sort_values(by=['__年代順', '__性別順']).drop(columns=['__年代順', '__性別順'])
        # do not write individual 金額_ピボット; will create combined sheets later

        # 点数ピボット
        pivot_point = df_money.pivot_table(index=["年代", "性別"], columns='年月', values='点数', fill_value=0)
        for m in months:
            if m not in pivot_point.columns:
                pivot_point[m] = 0
        pivot_point = pivot_point[months]
        # add 男女合計 rows
        rows = []
        for age in sorted(set([r[0] for r in pivot_point.index])):
            male = pivot_point.loc[(age, '男性')] if (age, '男性') in pivot_point.index else None
            female = pivot_point.loc[(age, '女性')] if (age, '女性') in pivot_point.index else None
            if male is None and female is None:
                continue
            vals = pd.Series(0, index=months)
            if male is not None:
                vals = vals.add(male, fill_value=0)
            if female is not None:
                vals = vals.add(female, fill_value=0)
            rows.append(((age, '男女合計'), vals))
        if rows:
            df_add = pd.DataFrame({idx: vals for idx, vals in rows}).T
            df_add.index = pd.MultiIndex.from_tuples(df_add.index, names=['年代', '性別'])
            pivot_point = pd.concat([pivot_point, df_add])
        pivot_point['合計'] = pivot_point.sum(axis=1)
        total_row_point = pivot_point.sum(axis=0)
        total_row_point.name = ("合計", "")
        pivot_point = pd.concat([pivot_point, pd.DataFrame([total_row_point])])
        # ensure index names exist so reset_index will create '年代'/'性別' columns
        if pivot_point.index.nlevels == 2:
            pivot_point.index.names = ['年代', '性別']
        else:
            pivot_point.index.name = '年代'
        point_out = pivot_point.reset_index()
        # 確認: ピボット後に必要列があるか
        if '年代' not in point_out.columns or '性別' not in point_out.columns:
            messagebox.showerror("エラー", f"ピボット後に '年代' または '性別' 列が見つかりません。columns={point_out.columns.tolist()}")
            try:
                writer.close()
            except Exception:
                pass
            return
        point_out['__年代順'] = point_out['年代'].map(decade_key)
        point_out['__性別順'] = point_out['性別'].map(lambda x: sex_order.get(x, 99))
        point_out = point_out.sort_values(by=['__年代順', '__性別順']).drop(columns=['__年代順', '__性別順'])
        # do not write individual 点数_ピボット; will create combined sheets later

        # --- 総合計シート ---
        try:
            # for each month sum across all rows
            def add_total_series(pivotdf):
                s = pivotdf[months].sum(axis=0)
                s['合計'] = s.sum()
                return s
            total_person = add_total_series(pivot_person)
            total_money = add_total_series(pivot_money)
            total_point = add_total_series(pivot_point)
            total_df = pd.DataFrame({"指標": ["人数合計", "金額合計", "点数合計"]})
            for m in months:
                total_df[m] = [total_person[m], total_money[m], total_point[m]]
            total_df['合計'] = [total_person['合計'], total_money['合計'], total_point['合計']]
            # do not write 総合計 sheet separately; create combined sheets per 店舗区分
        except Exception as e:
            # if total calculation fails, continue; totals_df will be constructed per-group or as zeros
            print(f"総合計計算エラー: {e}")
            total_df = pd.DataFrame()
        # --- まとめシート作成（店舗区分ごと） ---
        try:
            groups = [
                ('PYRENEXJP', lambda d: d[d['店舗区分'] == 'PYRENEXJP']),
                ('FRAME', lambda d: d[d['店舗区分'] != 'PYRENEXJP'])
            ]
            for gname, selector in groups:
                df_grp = selector(df)
                # empty group -> write empty sheet
                if df_grp.empty:
                    pd.DataFrame().to_excel(writer, sheet_name=f"まとめ_ピボット_{gname}")
                    continue

                # helper to build pivot and totals
                def build_pivots(dgrp):
                    # 人数
                    # 人数: 各受注ごとの点数合計の符号を人数に反映（正→+1, 負→-1, 0→0）
                    df_order_points_g = dgrp.groupby(["年月", "年代", "性別", "受注№"])['点数'].sum().reset_index()
                    df_order_points_g['__sign'] = df_order_points_g['点数'].apply(lambda x: 1 if x > 0 else (-1 if x < 0 else 0))
                    df_pers = df_order_points_g.groupby(["年月", "年代", "性別"])['__sign'].sum().reset_index(name='人数')
                    pivot_p = df_pers.pivot_table(index=["年代", "性別"], columns='年月', values='人数', fill_value=0)
                    for m in months:
                        if m not in pivot_p.columns:
                            pivot_p[m] = 0
                    pivot_p = pivot_p[months]
                    # add 男女合計 rows (once)
                    rows = []
                    ages = sorted(set([r[0] for r in pivot_p.index]))
                    for age in ages:
                        male = pivot_p.loc[(age, '男性')] if (age, '男性') in pivot_p.index else None
                        female = pivot_p.loc[(age, '女性')] if (age, '女性') in pivot_p.index else None
                        if male is None and female is None:
                            continue
                        vals = pd.Series(0, index=months)
                        if male is not None:
                            vals = vals.add(male, fill_value=0)
                        if female is not None:
                            vals = vals.add(female, fill_value=0)
                        rows.append(((age, '男女合計'), vals))
                    if rows:
                        df_add = pd.DataFrame({idx: vals for idx, vals in rows}).T
                        df_add.index = pd.MultiIndex.from_tuples(df_add.index, names=['年代', '性別'])
                        pivot_p = pd.concat([pivot_p, df_add])
                    pivot_p['合計'] = pivot_p[months].sum(axis=1)
                    total_p = pivot_p[months].sum(axis=0)
                    total_p['合計'] = total_p.sum()

                    total_p.name = ('合計', '')
                    pivot_p = pd.concat([pivot_p, pd.DataFrame([total_p])])
                    if pivot_p.index.nlevels == 2:
                        pivot_p.index.names = ['年代', '性別']
                    else:
                        pivot_p.index.name = '年代'
                    out_p = pivot_p.reset_index()
                    # normalize index-name columns if needed
                    if '年代' not in out_p.columns or '性別' not in out_p.columns:
                        cols = out_p.columns.tolist()
                        if 'level_0' in cols and 'level_1' in cols:
                            out_p = out_p.rename(columns={'level_0': '年代', 'level_1': '性別'})
                        elif len(cols) >= 2 and cols[0] not in months and cols[1] not in months:
                            out_p = out_p.rename(columns={cols[0]: '年代', cols[1]: '性別'})
                        else:
                            messagebox.showerror("エラー", f"ピボット後に '年代' または '性別' 列が見つかりません。columns={cols}")
                            raise
                    out_p['__年代順'] = out_p['年代'].map(decade_key)
                    out_p['__性別順'] = out_p['性別'].map(lambda x: sex_order.get(x, 99))
                    out_p = out_p.sort_values(by=['__年代順', '__性別順']).drop(columns=['__年代順', '__性別順'])

                    # 金額/点数
                    df_money_g = dgrp.groupby(["年月", "年代", "性別"]).agg({"税抜金額": "sum", "点数": "sum"}).reset_index()
                    pivot_m = df_money_g.pivot_table(index=["年代", "性別"], columns='年月', values='税抜金額', fill_value=0)
                    for m in months:
                        if m not in pivot_m.columns:
                            pivot_m[m] = 0
                    pivot_m = pivot_m[months]
                    # add 男女合計
                    rows = []
                    ages = sorted(set([r[0] for r in pivot_m.index]))
                    for age in ages:
                        male = pivot_m.loc[(age, '男性')] if (age, '男性') in pivot_m.index else None
                        female = pivot_m.loc[(age, '女性')] if (age, '女性') in pivot_m.index else None
                        if male is None and female is None:
                            continue
                        vals = pd.Series(0, index=months)
                        if male is not None:
                            vals = vals.add(male, fill_value=0)
                        if female is not None:
                            vals = vals.add(female, fill_value=0)
                        rows.append(((age, '男女合計'), vals))
                    if rows:
                        df_add = pd.DataFrame({idx: vals for idx, vals in rows}).T
                        df_add.index = pd.MultiIndex.from_tuples(df_add.index, names=['年代', '性別'])
                        pivot_m = pd.concat([pivot_m, df_add])
                    pivot_m['合計'] = pivot_m[months].sum(axis=1)
                    total_m = pivot_m[months].sum(axis=0)
                    total_m['合計'] = total_m.sum()
                    total_m.name = ('合計', '')
                    pivot_m = pd.concat([pivot_m, pd.DataFrame([total_m])])
                    if pivot_m.index.nlevels == 2:
                        pivot_m.index.names = ['年代', '性別']
                    else:
                        pivot_m.index.name = '年代'
                    out_m = pivot_m.reset_index()
                    # normalize index-name columns if needed
                    if '年代' not in out_m.columns or '性別' not in out_m.columns:
                        cols = out_m.columns.tolist()
                        if 'level_0' in cols and 'level_1' in cols:
                            out_m = out_m.rename(columns={'level_0': '年代', 'level_1': '性別'})
                        elif len(cols) >= 2 and cols[0] not in months and cols[1] not in months:
                            out_m = out_m.rename(columns={cols[0]: '年代', cols[1]: '性別'})
                        else:
                            messagebox.showerror("エラー", f"ピボット後に '年代' または '性別' 列が見つかりません。columns={cols}")
                            raise
                    out_m['__年代順'] = out_m['年代'].map(decade_key)
                    out_m['__性別順'] = out_m['性別'].map(lambda x: sex_order.get(x, 99))
                    out_m = out_m.sort_values(by=['__年代順', '__性別順']).drop(columns=['__年代順', '__性別順'])

                    # 点数
                    pivot_pnt = df_money_g.pivot_table(index=["年代", "性別"], columns='年月', values='点数', fill_value=0)
                    for m in months:
                        if m not in pivot_pnt.columns:
                            pivot_pnt[m] = 0
                    pivot_pnt = pivot_pnt[months]
                    rows = []
                    ages = sorted(set([r[0] for r in pivot_pnt.index]))
                    for age in ages:
                        male = pivot_pnt.loc[(age, '男性')] if (age, '男性') in pivot_pnt.index else None
                        female = pivot_pnt.loc[(age, '女性')] if (age, '女性') in pivot_pnt.index else None
                        if male is None and female is None:
                            continue
                        vals = pd.Series(0, index=months)
                        if male is not None:
                            vals = vals.add(male, fill_value=0)
                        if female is not None:
                            vals = vals.add(female, fill_value=0)
                        rows.append(((age, '男女合計'), vals))
                    if rows:
                        df_add = pd.DataFrame({idx: vals for idx, vals in rows}).T
                        df_add.index = pd.MultiIndex.from_tuples(df_add.index, names=['年代', '性別'])
                        pivot_pnt = pd.concat([pivot_pnt, df_add])
                    pivot_pnt['合計'] = pivot_pnt[months].sum(axis=1)
                    total_pnt = pivot_pnt[months].sum(axis=0)
                    total_pnt['合計'] = total_pnt.sum()
                    total_pnt.name = ('合計', '')
                    pivot_pnt = pd.concat([pivot_pnt, pd.DataFrame([total_pnt])])
                    if pivot_pnt.index.nlevels == 2:
                        pivot_pnt.index.names = ['年代', '性別']
                    else:
                        pivot_pnt.index.name = '年代'
                    out_pnt = pivot_pnt.reset_index()
                    # normalize index-name columns if needed
                    if '年代' not in out_pnt.columns or '性別' not in out_pnt.columns:
                        cols = out_pnt.columns.tolist()
                        if 'level_0' in cols and 'level_1' in cols:
                            out_pnt = out_pnt.rename(columns={'level_0': '年代', 'level_1': '性別'})
                        elif len(cols) >= 2 and cols[0] not in months and cols[1] not in months:
                            out_pnt = out_pnt.rename(columns={cols[0]: '年代', cols[1]: '性別'})
                        else:
                            messagebox.showerror("エラー", f"ピボット後に '年代' または '性別' 列が見つかりません。columns={cols}")
                            raise
                    out_pnt['__年代順'] = out_pnt['年代'].map(decade_key)
                    out_pnt['__性別順'] = out_pnt['性別'].map(lambda x: sex_order.get(x, 99))
                    out_pnt = out_pnt.sort_values(by=['__年代順', '__性別順']).drop(columns=['__年代順', '__性別順'])

                    return out_p, out_m, out_pnt, total_p, total_m, total_pnt

                person_df, money_df, point_df, total_person, total_money, total_point = build_pivots(df_grp)

                # prepare rows with 指標 and alignment
                base_cols = ['指標','年代','性別'] + months + ['合計']
                if not person_df.empty:
                    person_df.insert(0, '指標', '人数')
                else:
                    person_df = pd.DataFrame(columns=base_cols)
                if not money_df.empty:
                    money_df.insert(0, '指標', '金額')
                else:
                    money_df = pd.DataFrame(columns=base_cols)
                if not point_df.empty:
                    point_df.insert(0, '指標', '点数')
                else:
                    point_df = pd.DataFrame(columns=base_cols)

                cols_order = ['指標','年代','性別'] + months + ['合計']
                person_df = person_df.reindex(columns=cols_order, fill_value=0)
                money_df = money_df.reindex(columns=cols_order, fill_value=0)
                point_df = point_df.reindex(columns=cols_order, fill_value=0)

                totals_df = pd.DataFrame({'指標':['人数合計','金額合計','点数合計']})
                for m in months:
                    totals_df[m] = [total_person.get(m,0), total_money.get(m,0), total_point.get(m,0)]
                totals_df['合計'] = [total_person.get('合計',0), total_money.get('合計',0), total_point.get('合計',0)]
                totals_df['年代'] = ''
                totals_df['性別'] = ''
                totals_df = totals_df.reindex(columns=cols_order, fill_value=0)

                combined = pd.concat([person_df, money_df, point_df, totals_df], ignore_index=True, sort=False)
                combined.to_excel(writer, sheet_name=f'まとめ_ピボット_{gname}', index=False)

                # --- ブレイクダウン（階層行）シート ---
                try:
                    breakdown_parts = []
                    # ensure columns order
                    cols_order = ['指標','年代','性別'] + months + ['合計']
                    for label, df_block in (('人数', person_df), ('金額', money_df), ('点数', point_df)):
                        # header row with 指標 only
                        header = pd.DataFrame(columns=cols_order)
                        header.loc[0, '指標'] = label
                        breakdown_parts.append(header)
                        # ensure normalized block
                        block = df_block.reindex(columns=cols_order, fill_value=0)
                        breakdown_parts.append(block)
                    # totals
                    totals_block = totals_df.reindex(columns=cols_order, fill_value=0)
                    breakdown_parts.append(totals_block)

                    breakdown = pd.concat(breakdown_parts, ignore_index=True, sort=False)
                    breakdown.to_excel(writer, sheet_name=f'まとめ_ブレイクダウン_{gname}', index=False)
                except Exception as e:
                    print(f"ブレイクダウン作成エラー: {e}")
        except Exception as e:
            print(f"まとめシート作成エラー: {e}")
        finally:
            try:
                writer.close()
            except Exception:
                pass
        # 成功メッセージと参照DBパス表示
        try:
            db_used = get_db_path('frame.db')
            messagebox.showinfo('完了', f'✅ ブランド別年代別集計を出力しました：\n{full_path}\n参照DB: {db_used}')
        except Exception:
            messagebox.showinfo('完了', f'✅ ブランド別年代別集計を出力しました：\n{full_path}')

# 商品別売上集計ダウンロードボタン
tk.Button(window, text="商品別売上集計ダウンロード", command=lambda: download_sales_summary(selected_brand_var, mode='count')).pack(pady=10)
tk.Button(window, text="商品別売上集計（金額）ダウンロード", command=lambda: download_sales_summary(selected_brand_var, mode='amount')).pack(pady=10)
tk.Label(window, text="--　以下は期間のみ反映　--", font=("Arial", 10)).pack(pady=10)
tk.Button(window, text="店舗別売上集計ダウンロード", command=lambda: download_sales_summaryall()).pack(pady=10)
tk.Button(window, text="ブランド別合計ダウンロード", command=download_brand_age_summary).pack(pady=10)

# 閉じるボタン
tk.Button(window, text="閉じる", command=window.destroy).pack(pady=20)

window.mainloop()
