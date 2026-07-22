import sqlite3
import pandas as pd

db_path = "D:/Griffin Dropbox/Harada Tetsuro/nakashima/DB/frame.db"

conn = sqlite3.connect(db_path)
cur = conn.cursor()

# 税抜金額の合計を取得
sql = "SELECT SUM(税抜金額) AS 税抜金額合計 FROM orders"
cur.execute(sql)

result = cur.fetchone()
print("税抜金額合計:", result[0])



conn.close()


print("更新・エクスポート完了")