import sqlite3
import pandas as pd

# advertisement.dbのad_costsテーブルを全件取得
conn = sqlite3.connect('advertisement.db')
df = pd.read_sql('SELECT * FROM ad_costs', conn)
conn.close()

print('【DB内容（先頭20件）】')
print(df.head(20))

# 必要ならCSV出力
# df.to_csv('ad_costs_all.csv', index=False)
