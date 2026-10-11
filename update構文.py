import sqlite3
import pandas as pd

# DBファイルのパス
db_path = "C:/Users/webma/Griffin Dropbox/Harada Tetsuro/nakashima/DB/product.db"

# 更新したい品番CDとカテゴリ
hinban_cd = "52713035"
category = "115000"
#category = None

# データベース接続とUPDATE実行
conn = sqlite3.connect(db_path)
cur = conn.cursor()

#sql = "UPDATE products SET 商品カテゴリ = ? WHERE 品番CD LIKE ?"
#sql = "UPDATE products SET 商品カテゴリ = ? WHERE 商品名 LIKE ?"
#cur.execute(sql, (category, f"%{hinban_cd}%"))
#sql = "UPDATE products SET ブランド = ? WHERE substr(品番CD, 1, 8) = ?"
#sql = "UPDATE products SET 商品カテゴリ2 = ? WHERE substr(品番CD, 1, 8) = ?"
#cur.execute(sql, (category, hinban_cd))

#sql = "UPDATE products SET 商品カテゴリ = ? WHERE substr(品番CD, 1, 8) = ?"
#cur.execute(sql, (category, hinban_cd))

sql = "UPDATE products SET 金額 = ? WHERE substr(品番CD, 1, 8) = ?"
cur.execute(sql, (category, hinban_cd))

conn.commit()

# productsテーブル全体を取得
df = pd.read_sql_query("SELECT * FROM products", conn)

# エクセルに書き出し
# エクセルに書き出し("products_export.xlsx", index=False)
df.to_excel(r"C:\Users\webma\Documents\GitHub\python\orders_export.xlsx", index=False)
conn.close()

print("更新・エクスポート完了")