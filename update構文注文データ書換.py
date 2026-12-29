import sqlite3
import pandas as pd

# DBファイルのパス
db_path = "C:/Users/webma/Griffin Dropbox/Harada Tetsuro/nakashima/DB/frame.db"

# 更新条件
year = "2026"
month = "12"
old_day = "19"
order_no = "443837"
shouhin_no = "909900250199"
#new_day = "20"
kosu="1"

# データベース接続とUPDATE実行
conn = sqlite3.connect(db_path)
cur = conn.cursor()

sql = "UPDATE orders SET 点数 = ? WHERE 年 = ? AND 月 = ? AND 受注日 = ? AND 受注№ = ? AND 品番 = ?"
cur.execute(sql, (kosu, year, month, old_day, order_no,shouhin_no))

conn.commit()
updated_count = cur.execute("SELECT changes()").fetchone()[0]

# 更新したデータの品名と税抜金額を表示
updated_rows = cur.execute(
    "SELECT 品名, 税抜金額 FROM orders WHERE 年 = ? AND 月 = ? AND 受注日 = ? AND 受注№ = ?",
    (year, month, kosu, order_no),
).fetchall()

print(f"更新件数: {updated_count}")
for product_name, tax_excluded_amount in updated_rows:
    print(f"品名: {product_name}, 税抜金額: {tax_excluded_amount}")

# ordersテーブル全体を取得
df = pd.read_sql_query("SELECT * FROM orders", conn)

# エクセルに書き出し
df.to_excel(r"C:\Users\webma\Documents\GitHub\python\orders_export.xlsx", index=False)

conn.close()

print("更新・エクスポート完了")