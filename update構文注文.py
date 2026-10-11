import sqlite3
import pandas as pd

# DBファイルのパス
db_path = "C:/Users/webma/Griffin Dropbox/Harada Tetsuro/nakashima/DB/frame.db"

# 更新したい品番CDとカテゴリ
hinban_cd = "2002360"
category = "PYRENEX"
chumonNO = "442561"
hiduke = "29"
size="36"


# データベース接続とUPDATE実行
conn = sqlite3.connect(db_path)
cur = conn.cursor()

#sql = "UPDATE products SET 商品カテゴリ = ? WHERE 品番 LIKE ?"
#sql = "UPDATE products SET 商品カテゴリ = ? WHERE 商品名 LIKE ?"
#cur.execute(sql, (category, f"%{hinban_cd}%"))
#sql = "UPDATE products SET 商品カテゴリ = ? WHERE substr(品番, 1, 8) = ?"
#cur.execute(sql, (category, hinban_cd))
#sql = "UPDATE orders SET ブランド = ? WHERE substr(受注№, 1, 7) = ?"
#cur.execute(sql, (category, hinban_cd))


sql = "UPDATE orders SET サイズ = ? WHERE 受注№ = ?"
cur.execute(sql, (size, chumonNO))

conn.commit()

# productsテーブル全体を取得
df = pd.read_sql_query("SELECT * FROM orders", conn)

# エクセルに書き出し
df.to_excel(r"C:\Users\webma\Documents\GitHub\python\orders_export.xlsx", index=False)

conn.close()

print("更新・エクスポート完了")