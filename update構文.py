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

# 税込金額が0で、税抜金額が空欄(NULL または空文字・空白)の場合は税抜金額に0を入れる
sql = """
UPDATE products
SET 税抜金額 = 0
WHERE 税込金額 = 0
  AND (税抜金額 IS NULL OR TRIM(CAST(税抜金額 AS TEXT)) = '')
"""
cur.execute(sql)
print(f"税抜金額を0に補完した件数: {cur.rowcount}")

conn.commit()

# productsテーブル全体を取得
df = pd.read_sql_query("SELECT * FROM products", conn)

# エクセルに書き出し
df.to_excel(r"C:\Users\webma\Documents\GitHub\python\orders_export.xlsx", index=False)
conn.close()

print("更新・エクスポート完了")