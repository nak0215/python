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
# ▼ 共通設定
# ============================================================

DOWNLOAD_DIR = r"C:\Users\frame\Griffin Dropbox\Harada Tetsuro\nakashima\auto_import(store)"
LOOKBACK_DAYS_IF_NO_LOG = 7  # ログが無い初回実行時、何日前まで遡るか

def get_brand_map():
    return {
        "72": "Owen Barry", "52": "Crockett&Jones", "69": "PYRENEX",
        "01": "BARBARIAN", "71": "BEORMA", "04": "SETTLER", "10": "McROSTIE",
        "70": "William Lockie", "53": "PASHMINA", "30": "WHITEHOUSE COX",
        "08": "Anderson & Co", "68": "FILSON", "59": "CANADA GOOSE",
        "35": "Northern Watters Knitwear"
    }

def get_db_path(db_filename):
    c_path = os.path.join('C:/Users/frame/Griffin Dropbox/Harada Tetsuro/nakashima/DB', db_filename)
    d_path = os.path.join('D:/Users/frame/Griffin Dropbox/Harada Tetsuro/nakashima/DB', db_filename)
    if os.path.exists(c_path):
        return c_path
    elif os.path.exists(d_path):
        return d_path
    else:
        return db_filename

STORE_NAME_TO_TABLE = {
    "FRAME青山": "aoyama_orders",
    "FRAME": "orders",
    "銀座マロニエゲート": "ginza_orders",
    "丸の内店": "marunouchi_orders",
}

def log(msg):
    """ファイルログのみ（画面出力なし）"""
    line = f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} {msg}"
    log_path = os.path.join(DOWNLOAD_DIR, "aoyama_import.log")
    with open(log_path, "a", encoding="utf-8") as f:
        f.write(line + "\n")

# ============================================================
# ▼ 取込履行ログ管理
# ============================================================

def init_import_log_table():
    conn = sqlite3.connect(get_db_path("store.db"))
    conn.execute("""
        CREATE TABLE IF NOT EXISTS import_log (
            日付 TEXT PRIMARY KEY,
            status TEXT,
            imported_count INTEGER,
            message TEXT,
            timestamp TEXT
        )
    """)
    conn.commit()
    conn.close()

def get_last_success_date():
    conn = sqlite3.connect(get_db_path("store.db"))
    cursor = conn.execute(
        "SELECT MAX(日付) FROM import_log WHERE status = 'success'"
    )
    row = cursor.fetchone()
    conn.close()
    if row and row[0]:
        return datetime.strptime(row[0], "%Y-%m-%d").date()
    return None

def mark_import_result(date_obj, status, count=0, message=""):
    conn = sqlite3.connect(get_db_path("store.db"))
    conn.execute("""
        INSERT INTO import_log (日付, status, imported_count, message, timestamp)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(日付) DO UPDATE SET
            status=excluded.status,
            imported_count=excluded.imported_count,
            message=excluded.message,
            timestamp=excluded.timestamp
    """, (date_obj.strftime("%Y-%m-%d"), status, count, message,
          datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
    conn.commit()
    conn.close()

def get_missing_dates():
    """前回成功日の翌日 ～ 前日 までの未取込日リストを返す"""
    yesterday = (datetime.now() - timedelta(days=1)).date()
    last_success = get_last_success_date()

    if last_success is None:
        start_date = yesterday - timedelta(days=LOOKBACK_DAYS_IF_NO_LOG - 1)
    else:
        start_date = last_success + timedelta(days=1)

    if start_date > yesterday:
        return []

    dates = []
    d = start_date
    while d <= yesterday:
        dates.append(d)
        d += timedelta(days=1)
    return dates


# ============================================================
# ▼ Selenium: 指定した1日分のCSVをダウンロード
# ============================================================

def login(driver):
    driver.get("https://asp-srv02.dealership.jp/pqnauu8c/login")
    driver.find_element(By.NAME, "accountCode").send_keys("999000")
    driver.find_element(By.NAME, "password").send_keys("999000")
    driver.find_element(By.CSS_SELECTOR, "input[type='submit']").click()

    WebDriverWait(driver, 10).until(
        EC.presence_of_element_located((By.ID, "menuButton0"))
    )
    driver.find_element(By.ID, "menuButton0").click()

    el = WebDriverWait(driver, 10).until(
        EC.visibility_of_element_located((By.CSS_SELECTOR, "a.menuBtn_sub[href='/pqnauu8c/salesDetailOutput']"))
    )
    before_url = driver.current_url
    ActionChains(driver).move_to_element(el).click().perform()
    time.sleep(1)
    if driver.current_url == before_url:
        driver.get(el.get_attribute("href"))

    WebDriverWait(driver, 10).until(
        EC.presence_of_element_located((By.ID, "searchBtn"))
    )

def logout(driver):
    """明示的にログアウトする"""
    try:
        el = WebDriverWait(driver, 5).until(
            EC.presence_of_element_located((By.CSS_SELECTOR, "a.logoutBtn[href='/pqnauu8c/logout']"))
        )
        driver.execute_script("arguments[0].click();", el)
        time.sleep(1)
        #log("ログアウトしました")
    except Exception as e:
        log(f"ログアウト処理でエラー（無視して続行): {e}")


def download_csv_for_date(driver, target_date):
    """指定日（datetime.date）のCSVをダウンロードする"""
    date_str = target_date.strftime("%Y/%m/%d")

    driver.execute_script(
        "document.getElementById('datepicker_from').value = arguments[0];", date_str
    )
    driver.execute_script(
        "document.getElementById('datepicker_to').value = arguments[0];", date_str
    )

    checkbox_ids = [
        "shopNameDispFlg", "salesDivisionDispFlg",
        "registerDateDispFlg", "salesPriceDispFlg"
    ]
    for cid in checkbox_ids:
        el_cb = driver.find_element(By.ID, cid)
        if not el_cb.is_selected():
            driver.execute_script("arguments[0].click();", el_cb)

    # ダウンロード前のCSV一覧（差分検知用）
    before_files = set(glob.glob(os.path.join(DOWNLOAD_DIR, "*.csv")))

    driver.find_element(By.ID, "searchBtn").click()
    time.sleep(2)

    btn = driver.find_element(By.CSS_SELECTOR, "input[value='CSVダウンロード']")
    driver.execute_script("arguments[0].click();", btn)

    # 新しいファイルが出現するまで待つ（最大15秒）
    new_file = None
    for _ in range(15):
        time.sleep(1)
        after_files = set(glob.glob(os.path.join(DOWNLOAD_DIR, "*.csv")))
        diff = after_files - before_files
        if diff:
            new_file = max(diff, key=os.path.getmtime)
            break

    return new_file


# ============================================================
# ▼ uploadstorefile（日付指定の削除→再挿入で冪等化）
# ============================================================

def uploadstorefile(filename, target_date=None):
    """
    target_date を渡すと、その日付の既存データを削除してから登録する（再実行安全）。
    target_date を渡さない場合は、ファイル名から年月のみ判定する従来動作。
    """
    m = re.search(r'_from(\d{8})', os.path.basename(filename))
    if not m:
        raise ValueError("ファイル名に 'fromYYYYMMDD' の形式がありません")
    yyyymmdd = m.group(1)
    year = int(yyyymmdd[:4])
    month = int(yyyymmdd[4:6])
    day = target_date.day if target_date else int(yyyymmdd[6:8])

    df = pd.read_csv(filename, dtype=str, encoding="cp932")

    if "店舗名" not in df.columns:
        raise ValueError("ファイルに'店舗名'列がありません")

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
        log(f"product.db カラー名取得エラー: {e}")
        color_map = {}

    db_name = get_db_path("store.db")
    conn = sqlite3.connect(db_name)
    cursor = conn.cursor()

    for table_name in STORE_NAME_TO_TABLE.values():
        cursor.execute(f"""
            CREATE TABLE IF NOT EXISTS {table_name} (
                品番 TEXT, 品名 TEXT, 色 TEXT, サイズ TEXT,
                税抜金額 INTEGER, 税込金額 INTEGER, 点数 INTEGER,
                年 INTEGER, 月 INTEGER, 受注日 INTEGER, ブランド TEXT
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
        conn.close()
        raise ValueError(f"列名が不足しています: {missing_cols}")

    # ── 冪等性のキモ：対象日の既存データを先に削除 ──
    if target_date is not None:
        for table_name in STORE_NAME_TO_TABLE.values():
            cursor.execute(
                f"DELETE FROM {table_name} WHERE 年=? AND 月=? AND 受注日=?",
                (year, month, day)
            )
        conn.commit()
        log(f"{target_date} の既存データを削除しました（再取込前のクリア）")

    skipped_stores = set()
    total_inserted = 0

    for store_name, df_store in df.groupby("店舗名"):
        store_name = str(store_name).strip().replace("　", "")
        table_name = STORE_NAME_TO_TABLE.get(store_name)
        if not table_name:
            skipped_stores.add(store_name)
            continue

        df_store = df_store.copy()

        if "販売区分" in df_store.columns and "登録日時" in df_store.columns:
            df_store["_販売区分"] = df_store["販売区分"].astype(str).str.strip()
            df_store["_日付"] = pd.to_datetime(df_store["登録日時"], errors="coerce").dt.date
            df_store["_売上数量"] = pd.to_numeric(df_store["売上数量"], errors="coerce").fillna(0)
            df_store["_金額"] = pd.to_numeric(df_store["金額"], errors="coerce").fillna(0)
            df_store["_元数量"] = df_store["_売上数量"]

            sale_mask = df_store["_販売区分"] == "売上"
            cancel_mask = df_store["_販売区分"] == "取消"
            cancel_groups = df_store[cancel_mask].groupby(["商品コード", "_日付"]).size()

            for (code, dt), cancel_count in cancel_groups.items():
                target_idx = df_store[
                    sale_mask & (df_store["商品コード"] == code) & (df_store["_日付"] == dt)
                ].index
                remaining = cancel_count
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
                columns=["_販売区分", "_日付", "_売上数量", "_金額", "_元数量"], errors="ignore"
            )

        df_selected = pd.DataFrame()
        df_selected["品番"] = (
            pd.to_numeric(df_store["商品コード"], errors="coerce")
            .fillna(0).astype(int).astype(str).str.zfill(12)
        )
        df_selected["税抜金額"] = pd.to_numeric(df_store["金額"], errors="coerce").fillna(0).astype(int)
        df_selected["点数"] = pd.to_numeric(df_store["売上数量"], errors="coerce").fillna(0).astype(int)

        def parse_product_name(s):
            if pd.isna(s):
                return ("", "", "")
            parts = s.rsplit('/', 2)
            if len(parts) == 3:
                return parts[0], parts[1], parts[2]
            elif len(parts) == 2:
                return parts[0], parts[1], ''
            return parts[0], '', ''

        parsed = df_store["商品名"].apply(parse_product_name)
        df_selected["品名"] = parsed.apply(lambda x: x[0])
        df_selected["色"] = parsed.apply(lambda x: x[1])

        def convert_size(val):
            if isinstance(val, str) and val.endswith('H') and val[:-1].isdigit():
                return str(float(val[:-1]) + 0.5)
            return val
        df_selected["サイズ"] = parsed.apply(lambda x: convert_size(x[2]))

        df_selected = df_selected[df_selected["点数"] != 0].copy()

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
            df_selected["受注日"] = day

        df_selected["年"] = year
        df_selected["月"] = month

        brand_map = get_brand_map()
        df_selected["ブランド"] = df_selected["品番"].astype(str).str[:2].map(brand_map).fillna("その他")

        df_selected.to_sql(table_name, conn, if_exists="append", index=False)
        total_inserted += len(df_selected)

    # ── 各テーブルの全データをCSV出力 ──
    for table_name in STORE_NAME_TO_TABLE.values():
        try:
            df_all = pd.read_sql(f"SELECT * FROM {table_name}", conn)
            output_path = os.path.join(DOWNLOAD_DIR, f"store_{table_name}_全データ出力.csv")
            df_all.to_csv(output_path, index=False, encoding="utf-8-sig")
        except Exception as e:
            log(f"{table_name} のCSV出力エラー: {e}")

    conn.close()

    if skipped_stores:
        log(f"スキップした店舗（未登録）: {', '.join(sorted(skipped_stores))}")

    return total_inserted


# ============================================================
# ▼ メイン処理
# ============================================================

def main():
    init_import_log_table()
    missing_dates = get_missing_dates()

    if not missing_dates:
        log("未取込日はありません。処理を終了します。")
        return

    log(f"未取込日: {[d.strftime('%Y-%m-%d') for d in missing_dates]}")

    options = webdriver.ChromeOptions()
    options.add_argument("--headless=new")
    options.add_argument("--window-size=1920,1080")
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

    # ヘッドレスモードでのダウンロード許可設定
    driver.execute_cdp_cmd("Page.setDownloadBehavior", {
        "behavior": "allow",
        "downloadPath": DOWNLOAD_DIR
    })


    try:
        login(driver)

        for target_date in missing_dates:
            try:
                log(f"=== {target_date} の処理を開始 ===")
                csv_path = download_csv_for_date(driver, target_date)

                if not csv_path:
                    raise RuntimeError("CSVファイルがダウンロードされませんでした")

                count = uploadstorefile(csv_path, target_date=target_date)
                mark_import_result(target_date, "success", count, "OK")
                log(f"{target_date}: {count}件 登録完了")

            except Exception as e:
                mark_import_result(target_date, "failed", 0, str(e))
                log(f"{target_date}: 失敗 - {e}")
                log("以降の日付処理を中断します（次回実行時にこの日付から再試行されます）")
                break

    finally:
        logout(driver)
        driver.quit()


if __name__ == "__main__":
    main()