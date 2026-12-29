import sqlite3
import pandas as pd

db_path = "C:/Users/webma/Griffin Dropbox/Harada Tetsuro/nakashima/DB/frame.db"

target_year = 2026
target_month = 11
target_date = 6
hinban = 527110810155

conn = sqlite3.connect(db_path)
cur = conn.cursor()

# 削除前に件数確認
sql_count = "SELECT COUNT(*) FROM orders WHERE 年 = ? AND 月 = ? AND 受注日 = ? AND 品番 = ?"
cur.execute(sql_count, (target_year, target_month, target_date, hinban))
count = cur.fetchone()[0]
print(f"削除対象件数: {count} 件")

# 削除実行
sql_delete = "DELETE FROM orders WHERE 年 = ? AND 月 = ? AND 受注日 = ? AND 品番 = ?"
cur.execute(sql_delete, (target_year, target_month, target_date, hinban))
conn.commit()
print(f"削除完了: {cur.rowcount} 件")

# 削除後の全件をCSV出力
df_all = pd.read_sql("SELECT * FROM orders", conn)
df_all.to_csv("frame_全データ出力.csv", index=False, encoding="utf-8-sig")
print(f"CSV出力完了: {len(df_all)} 件")

conn.close()