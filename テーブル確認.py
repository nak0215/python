import sqlite3

db_path = "framefukuoka.db"
conn = sqlite3.connect(db_path)
cursor = conn.cursor()

cursor.execute("SELECT name FROM sqlite_master WHERE type='table'")
tables = [row[0] for row in cursor.fetchall()]

print("全テーブル一覧:")
for t in tables:
    print(t)

conn.close()
