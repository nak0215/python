from selenium import webdriver
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from datetime import datetime, timedelta
import time
import glob
import os
import pandas as pd

# ▼ ダウンロードフォルダ
DOWNLOAD_DIR = r"C:\Users\webma\Desktop\nakashima"

# ▼ Chrome 設定（ChromeSeleniumProfile を使用）
options = webdriver.ChromeOptions()
options.add_argument(r"user-data-dir=C:\ChromeSeleniumProfile")  # ★重要：専用プロファイル

# options.add_argument("--headless")  # デバッグ時はコメントアウト
options.add_argument("--no-sandbox")
options.add_argument("--disable-dev-shm-usage")

# パスワード保存・通知などを完全無効化
prefs = {
    "download.default_directory": DOWNLOAD_DIR,
    "download.prompt_for_download": False,
    "download.directory_upgrade": True,
    "credentials_enable_service": False,
    "profile.password_manager_enabled": False,
    "profile.default_content_setting_values.notifications": 2
}
options.add_experimental_option("prefs", prefs)

# 自動化モードを隠す（初回画面を出にくくする）
options.add_experimental_option("excludeSwitches", ["enable-automation"])
options.add_experimental_option('useAutomationExtension', False)

# パスワード漏洩チェックを無効化
options.add_argument("--disable-features=PasswordManagerOnboarding,PasswordLeakDetection")
options.add_argument("--disable-popup-blocking")
options.add_argument("--disable-notifications")

driver = webdriver.Chrome(options=options)

# ▼ 1. ログインページへ
driver.get("https://asp-srv02.dealership.jp/pqnauu8c/login")

# ▼ 2. ID / PW 入力
driver.find_element(By.NAME, "accountCode").send_keys("999000")
driver.find_element(By.NAME, "password").send_keys("999000")

# ▼ ログイン実行
driver.find_element(By.CSS_SELECTOR, "input[type='submit']").click()

# ▼ 3. ログイン後のメニューが表示されるまで待つ
WebDriverWait(driver, 10).until(
    EC.presence_of_element_located((By.ID, "menuButton0"))
)

# ▼ 4. 「売上管理」をクリック（menuHandling(0) が動く）
driver.find_element(By.ID, "menuButton0").click()

# ▼ 5. 売上明細出力リンクが生成されるのを待ってクリック
WebDriverWait(driver, 10).until(
    EC.element_to_be_clickable((By.XPATH, "//a[@href='/pqnauu8c/salesDetailOutput']"))
).click()

# ▼ 6. 売上明細出力画面の読み込み待ち
WebDriverWait(driver, 10).until(
    EC.presence_of_element_located((By.ID, "searchBtn"))
)

# ▼ 7. 前日の日付をセット
yesterday = datetime.now() - timedelta(days=1)
date_str = yesterday.strftime("%Y/%m/%d")

driver.execute_script(
    "document.getElementById('datepicker_from').value = arguments[0];",
    date_str
)
driver.execute_script(
    "document.getElementById('datepicker_to').value = arguments[0];",
    date_str
)

# ▼ 8. チェックボックスを ON
checkbox_ids = [
    "shopNameDispFlg",
    "salesDivisionDispFlg",
    "registerDateDispFlg",
    "salesPriceDispFlg"
]

for cid in checkbox_ids:
    el = driver.find_element(By.ID, cid)
    if not el.is_selected():
        el.click()

# ▼ 9. 検索ボタンをクリック
driver.find_element(By.ID, "searchBtn").click()
time.sleep(2)

# ▼ 10. CSV ダウンロード
driver.find_element(By.CSS_SELECTOR, "input[value='CSVダウンロード']").click()
time.sleep(5)

driver.quit()
