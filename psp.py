from selenium import webdriver
from selenium.webdriver.chrome.options import Options
from bs4 import BeautifulSoup
import pandas as pd
import time

# --- Chromeをヘッドレスモードで起動 ---
options = Options()
options.add_argument("--headless")
driver = webdriver.Chrome(options=options)

# プラザ本店の台データURL
url = "https://plaza-grp.pt.teramoba2.com/honten/rack_info/"
driver.get(url)

# JSで描画されるので待機
time.sleep(5)

# HTMLを取得
soup = BeautifulSoup(driver.page_source, "html.parser")

# 例：各台の出玉データが入っているdivを探す
machines = []
for div in soup.select("div.machine_data"):  # 実際のクラス名は要確認
    machine_no = div.select_one(".machine_no").get_text(strip=True)
    graph_data = div.get("data-graph")  # 出玉グラフデータが属性で埋め込まれている場合あり
    machines.append({"台番号": machine_no, "出玉グラフ": graph_data})

df = pd.DataFrame(machines)
print(df.head())

driver.quit()
