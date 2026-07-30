import sqlite3
import os

def get_db_path(db_filename):
    c_path = os.path.join('C:/Users/webma/Griffin Dropbox/Harada Tetsuro/nakashima/DB', db_filename)
    d_path = os.path.join('D:/Users/webma/Griffin Dropbox/Harada Tetsuro/nakashima/DB', db_filename)
    if os.path.exists(c_path):
        return c_path
    elif os.path.exists(d_path):
        return d_path
    else:
        return db_filename  # カレントディレクトリ

def search_product(product_code):
    """product.db から品番を検索"""
    db_name = get_db_path("product.db")
    print(f"DBパス: {db_name}")
    
    if not os.path.exists(db_name):
        print(f"エラー: {db_name} が見つかりません")
        return
    
    conn = sqlite3.connect(db_name)
    cursor = conn.cursor()
    
    # 品番の先頭8桁で検索
    search_code = str(product_code)[:8]
    
    # クエリ1: 完全一致 (品番CD)
    cursor.execute("SELECT * FROM products WHERE 品番CD = ?", (search_code,))
    rows = cursor.fetchall()
    
    if rows:
        print(f"\n【完全一致】品番 {search_code}:")
        print("─" * 120)
        cursor.execute("PRAGMA table_info(products)")
        columns = [row[1] for row in cursor.fetchall()]
        print(f"列名: {', '.join(columns)}")
        print("─" * 120)
        for row in rows:
            print(row)
        print(f"（全 {len(rows)} 件）\n")
    else:
        print(f"\n【完全一致】品番 {search_code}: 見つかりません")
    
    # クエリ2: 前方一致（複数候補があれば）
    cursor.execute("SELECT * FROM products WHERE 品番CD LIKE ? LIMIT 20", (search_code + '%',))
    rows = cursor.fetchall()
    
    if rows and len(rows) > 1:
        print(f"\n【前方一致】品番が {search_code} で始まる商品（最大20件）:")
        print("─" * 120)
        for row in rows:
            print(row)
        print(f"（表示: 全 {len(rows)} 件）\n")
    
    conn.close()

if __name__ == "__main__":
    # 検索対象の品番を指定（複数可）
    search_codes = [
        #"52710013",
        #"01588450",
        "52713035"
    ]
    
    for code in search_codes:
        search_product(code)
