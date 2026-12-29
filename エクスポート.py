import sqlite3
import pandas as pd

# DBファイルのパス
db_path = "C:/Users/webma/Griffin Dropbox/Harada Tetsuro/nakashima/DB/product.db"



# データベース接続とUPDATE実行
conn = sqlite3.connect(db_path)
cur = conn.cursor()

conn.commit()

# productsテーブル全体を取得
df = pd.read_sql_query("SELECT * FROM products", conn)

# エクセルに書き出し
df.to_excel(r"C:\Users\webma\Documents\GitHub\python\products_export.xlsx", index=False)
conn.close()

print("更新・エクスポート完了")