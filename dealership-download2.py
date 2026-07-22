from selenium import webdriver
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.common.action_chains import ActionChains
from datetime import datetime, timedelta
import time
import glob
import os
import pandas as pd

# ▼ ダウンロードフォルダ
DOWNLOAD_DIR = r"ダウンロード"

# ▼ Chrome 設定（プロファイルは使わない）
options = webdriver.ChromeOptions()
# options.add_argument("--headless")  # デバッグ時はコメントアウト
options.add_argument("--no-sandbox")
options.add_argument("--disable-dev-shm-usage")

# パスワード保存・通知・漏洩チェックなどを完全無効化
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

# 自動化モードを隠す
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

    # ▼ ログイン実行
    driver.find_element(By.CSS_SELECTOR, "input[type='submit']").click()

    # ▼ 3. ログイン後の画面が表示されるまで待つ
    WebDriverWait(driver, 10).until(
        EC.presence_of_element_located((By.ID, "menuButton0"))
    )

    # ▼ 4. 「売上管理」をクリック
    driver.find_element(By.ID, "menuButton0").click()

    # ▼ 5. サブメニューのリンクが見えるまで待ってクリック
    el = WebDriverWait(driver, 10).until(
        EC.visibility_of_element_located((By.CSS_SELECTOR, "a.menuBtn_sub[href='/pqnauu8c/salesDetailOutput']"))
    )
    before_url = driver.current_url
    ActionChains(driver).move_to_element(el).click().perform()
    time.sleep(1)

    # クリックで遷移しなければ、hrefから直接遷移
    if driver.current_url == before_url:
        href = el.get_attribute("href")
        driver.get(href)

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

    # ▼ 8. チェックボックスを ON（非表示要素のためJSクリック）
    checkbox_ids = [
        "shopNameDispFlg",
        "salesDivisionDispFlg",
        "registerDateDispFlg",
        "salesPriceDispFlg"
    ]

    for cid in checkbox_ids:
        el = driver.find_element(By.ID, cid)
        if not el.is_selected():
            driver.execute_script("arguments[0].click();", el)

    # ▼ 9. 検索ボタンをクリック
    driver.find_element(By.ID, "searchBtn").click()
    time.sleep(2)

    # ▼ 10. CSV ダウンロード
    btn = driver.find_element(By.CSS_SELECTOR, "input[value='CSVダウンロード']")
    driver.execute_script("arguments[0].click();", btn)
    time.sleep(5)

finally:
    driver.quit()
