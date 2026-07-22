def process_aoyama_file(filename):
    import re
    import pandas as pd
    import sqlite3
    import os
    from tkinter import messagebox

    # ファイル名からfromの後の8桁日付を抽出し、年・月をセット
    m = re.search(r'_from(\d{8})', os.path.basename(filename))
    if not m:
        messagebox.showerror("エラー", "ファイル名に 'fromYYYYMMDD' の形式がありません")
        return
    yyyymmdd = m.group(1)
    year = int(yyyymmdd[:4])
    month = int(yyyymmdd[4:6])

    db_name = get_db_path("framefukuoka.db")
    conn = sqlite3.connect(db_name)
    cursor = conn.cursor()
    # テーブル作成（なければ）
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS aoyama_orders (
            品番 TEXT,
            品名 TEXT,
            色 TEXT,
            サイズ TEXT,
            税抜金額 INTEGER,
            税込金額 INTEGER,
            点数 INTEGER,
            年 INTEGER,
            月 INTEGER,
            ブランド TEXT
        )
    """)
    conn.commit()

    # Excel読込
    try:
        df = pd.read_excel(filename, dtype=str)
    except Exception as e:
        messagebox.showerror("エラー", f"Excelファイルの読込に失敗しました: {e}")
        conn.close()
        return

    # 列名マッピングと文字列分割
    required_cols = ["品番", "商品名", "単価", "売上数"]
    missing_cols = [col for col in required_cols if col not in df.columns]
    if missing_cols:
        messagebox.showerror("エラー", f"列名が不足しています: {missing_cols}")
        conn.close()
        return
    # 品番・単価・点数
    df_selected = pd.DataFrame()
    df_selected["品番"] = df["品番"]
    df_selected["税抜金額"] = pd.to_numeric(df["単価"], errors="coerce").fillna(0).astype(int)
    df_selected["点数"] = pd.to_numeric(df["売上数"], errors="coerce").fillna(0).astype(int)
    # 品名・色・サイズを商品名から分割
    def parse_product_name(s):
        if pd.isna(s):
            return ("", "", "")
        parts = s.rsplit('/', 2)
        if len(parts) == 3:
            pname, color, size = parts
        elif len(parts) == 2:
            pname, color = parts
            size = ''
        else:
            pname = parts[0]
            color = ''
            size = ''
        return pname, color, size
    parsed = df["商品名"].apply(parse_product_name)
    df_selected["品名"] = parsed.apply(lambda x: x[0])
    df_selected["色"] = parsed.apply(lambda x: x[1])
    df_selected["サイズ"] = parsed.apply(lambda x: x[2])

    # 点数が0の行は除外
    df_selected = df_selected[df_selected["点数"] != 0].copy()

    # 税込金額計算
    def calc_tax(price, y, m):
        if y < 2014 or (y == 2014 and m <= 3):
            rate = 1.05
        elif (y == 2014 and m >= 4) or (2014 < y < 2019) or (y == 2019 and m <= 9):
            rate = 1.08
        else:
            rate = 1.10
        return int(round(price * rate))
    df_selected["税込金額"] = df_selected["税抜金額"].apply(lambda x: calc_tax(x, year, month))

    # 年・月を追加
    df_selected["年"] = year
    df_selected["月"] = month

    # ブランド名追加（関数化したget_brand_mapを利用）
    brand_map = get_brand_map()
    df_selected["ブランド"] = df_selected["品番"].astype(str).str[:2].map(brand_map).fillna("その他")

    # DBへINSERT
    try:
        df_selected.to_sql("aoyama_orders", conn, if_exists="append", index=False)
        messagebox.showinfo("完了", f"✅ {len(df_selected)} 件を登録しました。")
    except Exception as e:
        messagebox.showerror("エラー", f"DB登録に失敗しました: {e}")

    df_all = pd.read_sql("SELECT * FROM aoyama_orders", conn)
    df_all.to_csv("frameaoyama_全データ出力.csv", index=False, encoding="utf-8-sig")
    conn.close()