from selenium import webdriver
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.common.action_chains import ActionChains
from datetime import datetime, timedelta
import time
import glob
import os
import re
import sqlite3
import pandas as pd
import tkinter as tk
from tkinter import messagebox

# ============================================================
# ▼ uploadstorefile 関連（既存コードから抜き取り）
# ============================================================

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
    c_path = os.path.join('C:/Griffin Dropbox/Harada Tetsuro/nakashima/DB', db_filename)
    d_path = os.path.join('D:/Griffin Dropbox/Harada Tetsuro/nakashima/DB', db_filename)
    if os.path.exists(c_path):
        return c_path
    elif os.path.exists(d_path):
        return d_path
    else:
        return db_filename  # カレントディレクトリ

# ファイルの店舗名からテーブルへのマッピング
STORE_NAME_TO_TABLE = {
    "FRAME青山": "aoyama_orders",
    "FRAME": "orders",
    "銀座マロニエゲート": "ginza_orders",
    "丸の内店": "marunouchi_orders",
}

def uploadstorefile(filename):

    m = re.search(r'_from(\d{8})', os.path.basename(filename))
    if not m:
        messagebox.showerror("エラー", "ファイル名に 'fromYYYYMMDD' の形式がありません")
        return
    yyyymmdd = m.group(1)
    year = int(yyyymmdd[:4])
    month = int(yyyymmdd[4:6])

    try:
        df = pd.read_csv(filename, dtype=str, encoding="cp932")
    except Exception as e:
        messagebox.showerror("エラー", f"CSVファイルの読込に失敗しました: {e}")
        return

    if "店舗名" not in df.columns:
        messagebox.showerror("エラー", "ファイルに'店舗名'列がありません")
        return

    # ── product.db からカラー名マップを取得 ──
    try:
        conn_prod = sqlite3.connect(get_db_path("product.db"))
        df_prod_color = pd.read_sql("SELECT 品番CD, カラーNO, カラー名 FROM products", conn_prod)
        conn_prod.close()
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

    skipped_stores = set()
    total_inserted = 0

    for store_name, df_store in df.groupby("店舗名"):
        store_name = str(store_name).strip().replace("　", "")
        table_name = STORE_NAME_TO_TABLE.get(store_name)

        if not table_name:
            skipped_stores.add(store_name)
            continue

        df_store = df_store.copy()

        # ── 取消処理：同じ商品コード×売上日の「売上」数量を減らし、取消行は除外 ──
        if "販売区分" in df_store.columns and "登録日時" in df_store.columns:
            df_store["_販売区分"] = df_store["販売区分"].astype(str).str.strip()
            df_store["_日付"] = pd.to_datetime(df_store["登録日時"], errors="coerce").dt.date
            df_store["_売上数量"] = pd.to_numeric(df_store["売上数量"], errors="coerce").fillna(0)
            df_store["_金額"] = pd.to_numeric(df_store["金額"], errors="coerce").fillna(0)
            df_store["_元数量"] = df_store["_売上数量"]

            sale_mask = df_store["_販売区分"] == "売上"
            cancel_mask = df_store["_販売区分"] == "取消"

            cancel_groups = (
                df_store.loc[cancel_mask, ["商品コード", "_日付", "_売上数量"]]
                .groupby(["商品コード", "_日付"], as_index=False)
                .sum()
                .rename(columns={"_売上数量": "_取消数量"})
            )

            for _, row in cancel_groups.iterrows():
                code = row["商品コード"]
                dt = row["_日付"]
                cancel_qty = int(row["_取消数量"])
                if cancel_qty <= 0:
                    continue

                target_idx = df_store[
                    sale_mask &
                    (df_store["商品コード"] == code) &
                    (df_store["_日付"] == dt)
                ].index
                remaining = cancel_qty
                for idx in target_idx:
                    if remaining <= 0:
                        break
                    current_qty = df_store.at[idx, "_売上数量"]
                    subtract = min(current_qty, remaining)
                    df_store.at[idx, "_売上数量"] -= subtract
                    remaining -= subtract

            unit_price = df_store["_金額"] / df_store["_元数量"].replace(0, pd.NA)
            df_store.loc[sale_mask, "_金額"] = (
                unit_price.loc[sale_mask] * df_store.loc[sale_mask, "_売上数量"]
            ).round(0)

            df_store.loc[sale_mask, "売上数量"] = df_store.loc[sale_mask, "_売上数量"]
            df_store.loc[sale_mask, "金額"] = df_store.loc[sale_mask, "_金額"]

            keep_mask = (~cancel_mask) & ~(sale_mask & (df_store["_売上数量"] <= 0))
            df_store = df_store[keep_mask].copy()

            df_store = df_store.drop(
                columns=["_販売区分", "_日付", "_売上数量", "_金額", "_元数量"],
                errors="ignore"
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
        df_selected["サイズ"] = parsed.apply(lambda x: convert_size(x[2]))

        df_selected = df_selected[df_selected["点数"] != 0].copy()

        # ── product.db の「カラー名」で色を上書き ──
        df_store_filtered = df_store.loc[df_selected.index]
        df_selected["品番10"] = df_store_filtered["商品コード"].astype(str).str[:10]

        mapped_color = df_selected["品番10"].map(color_map)
        df_selected["色"] = mapped_color.fillna(df_selected["色"])
        df_selected = df_selected.drop(columns=["品番10"])

        if "販売区分" in df_store.columns:
            minus_mask = df_store["販売区分"].str.strip().isin(["返品", "取消"])
            minus_mask = minus_mask.reindex(df_selected.index, fill_value=False)
            for col in ["税抜金額", "税込金額", "点数"]:
                if col in df_selected.columns:
                    df_selected.loc[minus_mask, col] = df_selected.loc[minus_mask, col] * -1

        df_selected = df_selected[df_selected["点数"] != 0].copy()

        def calc_tax(price, y, mo):
            if y < 2014 or (y == 2014 and mo <= 3):
                rate = 1.05
            elif (y == 2014 and mo >= 4) or (2014 < y < 2019) or (y == 2019 and mo <= 9):
                rate = 1.08
            else:
                rate = 1.10
            return int(round(price * rate))
        df_selected["税込金額"] = df_selected["税抜金額"].apply(lambda x: calc_tax(x, year, month))

        if "登録日時" in df_store.columns:
            parsed_dt = pd.to_datetime(df_store["登録日時"], errors="coerce")
            df_selected["受注日"] = parsed_dt.dt.day
            df_selected["受注日"] = pd.to_numeric(df_selected["受注日"], errors="coerce").astype("Int64")
        else:
            df_selected["受注日"] = pd.NA

        df_selected["年"] = year
        df_selected["月"] = month

        brand_map = get_brand_map()
        df_selected["ブランド"] = df_selected["品番"].astype(str).str[:2].map(brand_map).fillna("その他")

        try:
            df_selected.to_sql(table_name, conn, if_exists="append", index=False)
            total_inserted += len(df_selected)
        except Exception as e:
            messagebox.showerror("エラー", f"{store_name} のDB登録に失敗しました: {e}")

        # 各テーブルの全データをCSV出力
        conn2 = sqlite3.connect(db_name)
        for t_name in STORE_NAME_TO_TABLE.values():
            try:
                df_all = pd.read_sql(f"SELECT * FROM {t_name}", conn2)
                df_all.to_csv(
                    f"store_{t_name}_全データ出力.csv",
                    index=False, encoding="utf-8-sig"
                )
            except Exception as e:
                print(f"{t_name} のCSV出力エラー: {e}")
        conn2.close()

    conn.close()

    msg = f"✅ 合計 {total_inserted} 件を登録しました。"
    if skipped_stores:
        msg += f"\n\nスキップした店舗（STORE_NAME_TO_TABLEに未登録）:\n{', '.join(sorted(skipped_stores))}"
    messagebox.showinfo("完了", msg)


# ============================================================
# ▼ Selenium による CSV ダウンロード処理
# ============================================================

DOWNLOAD_DIR = r"D:\Griffin Dropbox\Harada Tetsuro\nakashima\storedata"

def download_sales_csv():
    options = webdriver.ChromeOptions()
    options.add_argument("--no-sandbox")
    options.add_argument("--disable-dev-shm-usage")

    prefs = {
        "download.default_directory": DOWNLOAD_DIR,
        "download.prompt_for_download": False,
        "download.directory_upgrade": True,
        "credentials_enable_service": False,
        "profile.password_manager_enabled": False,
        "profile.password_manager_leak_detection": False,
        "profile.default_content_setting_values.notifications": 2,
        "safebrowsing.enabled": False,
    }
    options.add_experimental_option("prefs", prefs)
    options.add_experimental_option("excludeSwitches", ["enable-automation"])
    options.add_experimental_option('useAutomationExtension', False)
    options.add_argument("--disable-features=PasswordLeakDetection,PasswordManagerOnboarding,PasswordChange,SafeBrowsingPasswordCheckIntegration,AutofillServerCommunication")
    options.add_argument("--disable-save-password-bubble")
    options.add_argument("--disable-popup-blocking")
    options.add_argument("--disable-notifications")

    driver = webdriver.Chrome(options=options)

    try:
        # ▼ 1. ログインページへ
        driver.get("https://asp-srv02.dealership.jp/pqnauu8c/login")

        # ▼ 2. ID / PW 入力
        driver.find_element(By.NAME, "accountCode").send_keys("999000")
        driver.find_element(By.NAME, "password").send_keys("999000")
        driver.find_element(By.CSS_SELECTOR, "input[type='submit']").click()

        # ▼ 3. ログイン後の画面待ち
        WebDriverWait(driver, 10).until(
            EC.presence_of_element_located((By.ID, "menuButton0"))
        )

        # ▼ 4. 「売上管理」をクリック
        driver.find_element(By.ID, "menuButton0").click()

        # ▼ 5. サブメニューのリンクをクリック
        el = WebDriverWait(driver, 10).until(
            EC.visibility_of_element_located((By.CSS_SELECTOR, "a.menuBtn_sub[href='/pqnauu8c/salesDetailOutput']"))
        )
        before_url = driver.current_url
        ActionChains(driver).move_to_element(el).click().perform()
        time.sleep(1)
        if driver.current_url == before_url:
            driver.get(el.get_attribute("href"))

        # ▼ 6. 売上明細出力画面の読み込み待ち
        WebDriverWait(driver, 10).until(
            EC.presence_of_element_located((By.ID, "searchBtn"))
        )

        # ▼ 7. 前日の日付をセット
        yesterday = datetime.now() - timedelta(days=1)
        date_str = yesterday.strftime("%Y/%m/%d")

        driver.execute_script(
            "document.getElementById('datepicker_from').value = arguments[0];", date_str
        )
        driver.execute_script(
            "document.getElementById('datepicker_to').value = arguments[0];", date_str
        )

        # ▼ 8. チェックボックスを ON（非表示要素のためJSクリック）
        checkbox_ids = [
            "shopNameDispFlg",
            "salesDivisionDispFlg",
            "registerDateDispFlg",
            "salesPriceDispFlg"
        ]
        for cid in checkbox_ids:
            el_cb = driver.find_element(By.ID, cid)
            if not el_cb.is_selected():
                driver.execute_script("arguments[0].click();", el_cb)

        # ▼ 9. 検索ボタンをクリック
        driver.find_element(By.ID, "searchBtn").click()
        time.sleep(2)

        # ▼ 10. CSV ダウンロード
        btn = driver.find_element(By.CSS_SELECTOR, "input[value='CSVダウンロード']")
        driver.execute_script("arguments[0].click();", btn)
        time.sleep(5)

    finally:
        driver.quit()


def get_latest_csv(download_dir=DOWNLOAD_DIR):
    files = glob.glob(os.path.join(download_dir, "*.csv"))
    if not files:
        return None
    return max(files, key=os.path.getmtime)


# ============================================================
# ▼ メイン処理
# ============================================================

if __name__ == "__main__":
    # tkinterのmessageboxを使うため、ルートウィンドウを隠して用意
    root = tk.Tk()
    root.withdraw()

    download_sales_csv()

    latest_csv = get_latest_csv()
    print("最新の CSV:", latest_csv)

    if latest_csv:
        uploadstorefile(latest_csv)
        print("DB登録処理を実行しました")
    else:
        messagebox.showerror("エラー", "CSV が見つかりませんでした")

    root.destroy()