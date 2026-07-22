import sqlite3

def get_db_path(db_filename):
    c_path = "C:/Griffin Dropbox/Harada Tetsuro/nakashima/DB/" + db_filename
    d_path = "D:/Griffin Dropbox/Harada Tetsuro/nakashima/DB/" + db_filename
    import os
    if os.path.exists(c_path):
        return c_path
    elif os.path.exists(d_path):
        return d_path
    return db_filename

conn = sqlite3.connect(get_db_path("store.db"))
cursor = conn.execute("SELECT * FROM import_log ORDER BY 日付 DESC")
rows = cursor.fetchall()

print(f"{'日付':<12} {'status':<10} {'件数':<6} {'message':<30} {'timestamp'}")
for row in rows:
    print(f"{row[0]:<12} {row[1]:<10} {row[2]:<6} {str(row[3])[:30]:<30} {row[4]}")

conn.close()