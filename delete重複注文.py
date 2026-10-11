import sqlite3
import pandas as pd
import os

def get_db_path(db_filename):
    c_path = f"C:/Users/webma/Griffin Dropbox/Harada Tetsuro/nakashima/DB/{db_filename}"
    return c_path

conn = sqlite3.connect(get_db_path("frame.db"))
df = pd.read_sql("SELECT rowid, * FROM orders WHERE 年=2026 AND 月=9 AND 受注日=20", conn)

# 重複行を特定（最初の1件を残して残りを削除）
dupes = df[df.duplicated(subset=["受注№", "品番", "税込金額"], keep="first")]
print(f"重複件数: {len(dupes)}")
print(dupes[["rowid", "受注№", "品番", "税込金額"]].head(10))

# ↓確認後にコメントを外して実行
rowids = dupes["rowid"].tolist()
conn.execute(f"DELETE FROM orders WHERE rowid IN ({','.join(map(str, rowids))})")
conn.commit()
print("削除完了")

conn.close()