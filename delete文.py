import sqlite3
import pandas as pd

# DBファイルのパス
db_path = "C:/Users/webma/Griffin Dropbox/Harada Tetsuro/nakashima/DB/frame.db"

# 削除条件
year = "2026"
month = "12"
day = "20"
order_no = "443837返品"
shouhin_no = "909900250199"

conn = sqlite3.connect(db_path)
cur = conn.cursor()

where_sql = "WHERE 年 = ? AND 月 = ? AND 受注日 = ? AND 受注№ = ? AND 品番 = ?"
params = (year, month, day, order_no, shouhin_no)

# 削除前に対象行を確認
target_rows = cur.execute(
    f"SELECT 品名, 税抜金額 FROM orders {where_sql}", params
).fetchall()

print(f"削除対象件数: {len(target_rows)}")
for product_name, tax_excluded_amount in target_rows:
    print(f"品名: {product_name}, 税抜金額: {tax_excluded_amount}")

# 確認してから削除
if target_rows:
    answer = input("この内容を削除しますか？ (y/n): ")
    if answer.lower() == "y":
        cur.execute(f"DELETE FROM orders {where_sql}", params)
        conn.commit()
        print(f"削除件数: {cur.rowcount}")
    else:
        print("削除をキャンセルしました")
else:
    print("該当データがありません")

# ordersテーブル全体を取得してエクセルに書き出し
df = pd.read_sql_query("SELECT * FROM orders", conn)
df.to_excel(r"C:\Users\webma\Documents\GitHub\python\orders_export.xlsx", index=False)

conn.close()

print("削除・エクスポート完了")