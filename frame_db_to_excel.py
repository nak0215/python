import sqlite3
import pandas as pd

def export_all_tables_to_excel(db_path, excel_path):
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    # 全テーブル名取得
    cursor.execute("SELECT name FROM sqlite_master WHERE type='table'")
    tables = [row[0] for row in cursor.fetchall()]
    with pd.ExcelWriter(excel_path) as writer:
        for table in tables:
            df = pd.read_sql(f'SELECT * FROM {table}', conn)
            df.to_excel(writer, sheet_name=table, index=False)
    conn.close()
    print(f"{excel_path} に全テーブルを書き出しました")

def count_rows_in_tables(db_path):
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    cursor.execute("SELECT name FROM sqlite_master WHERE type='table'")
    tables = [row[0] for row in cursor.fetchall()]
    for table in tables:
        cursor.execute(f"SELECT COUNT(*) FROM {table}")
        count = cursor.fetchone()[0]
        print(f"{table}: {count}件")
    conn.close()

if __name__ == "__main__":
    export_all_tables_to_excel('advertisement.db', 'advertisement_全データ出力.xlsx')
    count_rows_in_tables('advertisement.db')
