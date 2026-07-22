import sqlite3
import pandas as pd

db_path = 'D:/Griffin Dropbox/Harada Tetsuro/nakashima/DB/frame.db'
conn = sqlite3.connect(db_path)
cur = conn.cursor()

# 店舗区分列がなければ追加
try:
    cur.execute("ALTER TABLE orders ADD COLUMN 店舗区分 TEXT")
    conn.commit()
except sqlite3.OperationalError:
    pass  # 既に列がある場合は無視

df = pd.read_sql_query('SELECT * FROM orders', conn)

def judge(row):
    val = str(row['受注№'])
    if '-' in val:
        return 'FRAME楽天'
    import re
    nums = re.findall(r"(\d+)", val)
    for n in nums:
        if int(n) >= 2000001:
            return 'PYRENEXJP'
    return 'FRAME'

df['店舗区分'] = df.apply(judge, axis=1)

# テーブルを上書き
df.to_sql('orders', conn, if_exists='replace', index=False)

# エクセル出力
df.to_excel('frame_全データ出力_店舗区分付.xlsx', index=False)

conn.close()
print('処理完了')