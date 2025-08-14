def safe_numeric(val):
    if isinstance(val, bytes):
        return int.from_bytes(val, 'little')
    return float(val)
    def safe_numeric(val):
        if isinstance(val, bytes):
            return int.from_bytes(val, 'little')
        return float(val)
import pandas as pd
import sqlite3
import re
import os

# --- 指標列名統一関数 ---
def unify_columns(df):
    def find_and_numeric(df, candidates, new_col):
        found = None
        # 完全一致優先
        for cand in candidates:
            if cand in df.columns:
                found = cand
                break
        # 部分一致（ただし「平均」を含む列は除外）
        if not found:
            for col in df.columns:
                for cand in candidates:
                    if (cand in col) and ("平均" not in col):
                        found = col
                        break
                if found:
                    break
        # デバッグ: どのカラムから拾ったか出力
        if found:
            print(f'【unify_columnsデバッグ】{new_col} ← "{found}" から取得')
            print(f'  先頭5件: {list(df[found].head(5))}')
            def to_numeric_with_comma(x):
                if isinstance(x, bytes):
                    return int.from_bytes(x, 'little')
                if isinstance(x, str):
                    x = x.replace(',', '')
                return pd.to_numeric(x, errors="coerce")
            df[new_col] = df[found].apply(to_numeric_with_comma).fillna(0)
        else:
            print(f'【unify_columnsデバッグ】{new_col} ← 対応カラムなし（0で埋める）')
            df[new_col] = 0
        return df

    # 費用（コスト・金額も含めて統一）
    df = find_and_numeric(df, ["費用", "コスト", "金額"], "費用")
    # コンバージョン
    df = find_and_numeric(df, ["コンバージョン", "コンバージョン数"], "コンバージョン")
    # 表示回数
    df = find_and_numeric(df, ["表示回数", "インプレッション数"], "表示回数")
    # クリック数
    df = find_and_numeric(df, ["クリック数"], "クリック数")
    print(f'  先頭5件2: {list(df["クリック数"].head(5))}')
    return df

# === ブランドカテゴリIDリスト ===
brand_category_map = {
    "BEORMA": [687,693,694,701,690,689,692,691,714,700,698,696,695],
    "Crockett&Jones": [3,713,712,711,710,709,708,707,706,705,704,676,675,674,673,668,518,440,697,141,47,46,48,49],
    "BARBARIAN": [2,57,322,321,323,467,703,180,179,178,177,176,60,189,188,65,64,59,115,114,68,67,66,58,326,325,324,212,181,685,182,62,340,71,70,686,61,100,74,73,142],
    "WHITEHOUSE COX": [1,683,22,28,23,678,155,519,479,125,682,679,677,458,453,438,424,389,385,472,356,680,381,354,357,25,166,165,163,684,164,478,170,167,169,475,476,477,353,168,158,17,43,41,40,16],
    "PYRENEX": [8]
}

# === 条件2の語句マップ ===
brand_keyword_map = [
    ("BARBARIAN", ["barbarian"]),
    ("WHITEHOUSE COX", ["whitehouse"]),
    ("Crockett&Jones", ["crockett", "coniston2", "chelsea12", \
        "https://www.frame.jp/blog/all/feature/horween_shell_cordovan_collection/", \
        "https://www.frame.jp/blog/all/feature/yale_genuin_shell_cordovan/", \
        "https://www.frame.jp/blog/all/goodyear-welt-process/"]),
    ("PYRENEX", ["pyrenex"]),
    ("BEORMA", ["beorma"])
]

def get_brand_from_landing(landing, db_conn):
    # 条件1: 商品詳細ページ
    m = re.match(r"https://www.frame.jp/products/detail/(\d+)", landing)
    if m:
        prod_id = m.group(1)
        # product.dbからID→ブランド取得（IDをstr型で比較）
        try:
            df = pd.read_sql("SELECT ブランド FROM products WHERE CAST(ID AS TEXT)=? LIMIT 1", db_conn, params=(str(prod_id),))
            if not df.empty:
                return df.iloc[0,0]
        except Exception:
            pass
    # 条件2: キーワード
    for brand, keywords in brand_keyword_map:
        for kw in keywords:
            if kw in landing:
                return brand
    # 条件3: カテゴリリスト
    m2 = re.match(r"https://www.frame.jp/products/list\?category_id=(\d+)", landing)
    if m2:
        cat_id = int(m2.group(1))
        for brand, id_list in brand_category_map.items():
            if cat_id in id_list:
                return brand
    return "その他"

def insert_ad_costs(year_month, brand, ad_type, cost, conversion, impressions, clicks):
    conn = sqlite3.connect('advertisement.db')
    cur = conn.cursor()
    # 既存データがあるか確認
    cur.execute('SELECT id FROM ad_costs WHERE 年月=? AND ブランド=? AND 広告種別=?', (year_month, brand, ad_type))
    row = cur.fetchone()
    if row:
        # 既存レコードがあればUPDATE
        cur.execute(
            'UPDATE ad_costs SET 費用=?, コンバージョン=?, 表示回数=?, クリック数=? WHERE id=?',
            (cost, conversion, impressions, clicks, row[0])
        )
    else:
        # なければINSERT
        cur.execute(
            'INSERT INTO ad_costs (年月, ブランド, 広告種別, 費用, コンバージョン, 表示回数, クリック数) VALUES (?, ?, ?, ?, ?, ?, ?)',
            (year_month, brand, ad_type, cost, conversion, impressions, clicks)
        )
    conn.commit()
    conn.close()

# キャンペーン名→ブランド名マップ（Google/Yahoo用）
campaign_brand_map = {
    # Google
    '検索向け_クロケットジョーンズ': 'Crockett&Jones',
    '検索向け_ホワイトハウスコックス': 'WHITEHOUSE COX',
    '【C&J】デマンド ジェネレーション': 'Crockett&Jones',
    '検索向け_べオーマ': 'BEORMA',
    '検索向け_バーバリアン': 'BARBARIAN',
    '検索向け_ピレネックス': 'PYRENEX',
    # Yahoo
    'べオーマ': 'BEORMA',
    'べオーマ動的検索連動型広告': 'BEORMA',
    'ピレネックス': 'PYRENEX',
    'クロケットジョーンズ': 'Crockett&Jones',
    'バーバリアン': 'BARBARIAN',
}

def main():
    # ad_costsテーブルがなければ作成
    conn = sqlite3.connect('advertisement.db')
    conn.execute('''
        CREATE TABLE IF NOT EXISTS ad_costs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            年月 TEXT,
            ブランド TEXT,
            広告種別 TEXT,
            費用 REAL,
            コンバージョン REAL,
            表示回数 INTEGER,
            クリック数 INTEGER
        )
    ''')
    conn.close()
    # CSV読込（3行目をヘッダーとして、エンコーディング自動判定）
    csv_path = filedialog.askopenfilename(title="CSVファイルを選択", filetypes=[("CSV Files", "*.csv")])
    if not csv_path:
        print("キャンセルされました")
        return
    fname = os.path.basename(csv_path)
    # ファイル名で広告種別・年月抽出
    ad_type = None
    year_month = None
    if fname.startswith('ランディング ページ レポート'):
        ad_type = 'google広告(ランディング)'
        m = re.search(r'(\d{6})', fname)
        if m:
            year_month = m.group(1)
    elif fname.startswith('キャンペーン レポート'):
        ad_type = 'google広告'
        m = re.search(r'(\d{6})', fname)
        if m:
            year_month = m.group(1)
    elif fname.startswith('154905_Campaign_'):
        ad_type = 'Yahoo広告'
        m = re.search(r'(\d{8})_\d{8}', fname)
        if m:
            year_month = m.group(1)[:6]
    else:
        print('未対応のファイル名です:', fname)
        return
    if not year_month:
        print('年月がファイル名から抽出できません:', fname)
        return
    # ファイル種別ごとに処理分岐
    if fname.startswith('ランディング ページ レポート'):
        # 既存ロジックでブランド判定・費用集計
        encodings = ["cp932", "utf-8-sig", "utf-8"]
        df = None
        for enc in encodings:
            try:
                df = pd.read_csv(csv_path, header=2, dtype=str, encoding=enc, on_bad_lines='skip')
                break
            except UnicodeDecodeError:
                continue
        if df is None:
            print("CSVのエンコーディング判定に失敗しました")
            return
        df = df[~df.iloc[:,0].str.contains("合計", na=False)]
        db_path = "product.db"
        conn = sqlite3.connect(db_path)
        df["ブランド"] = df.iloc[:,0].apply(lambda x: get_brand_from_landing(str(x), conn))
        conn.close()
        cost_col = None
        for col in df.columns:
            col_clean = col.strip().replace("　", "")
            if ("費用" in col_clean) or ("コスト" in col_clean) or ("金額" in col_clean):
                cost_col = col
                break
        if not cost_col:
            print("費用列が見つかりません")
            print(f"カラム一覧: {list(df.columns)}")
            return
        df[cost_col] = pd.to_numeric(df[cost_col], errors="coerce").fillna(0)
        df = unify_columns(df)
        # デバッグ: 数値化後の主要指標を表示
        #print('【unify_columns後デバッグ】df（先頭10件）:')
        #print(df[["ブランド", "費用", "コンバージョン", "表示回数", "クリック数"]].head(10))
        summary = df.groupby("ブランド")["費用"].sum().reset_index()
        print('【groupby直後summary】')
        print(summary)
        for _, row in summary.iterrows():
            if row["ブランド"] in ["BARBARIAN","BEORMA","Crockett&Jones","PYRENEX","WHITEHOUSE COX"]:
                brand_df = df[df["ブランド"] == row["ブランド"]]
                
                conversion = brand_df["コンバージョン"].sum()
                impressions = brand_df["表示回数"].sum()
                clicks = brand_df["クリック数"].sum()
                conversion = safe_numeric(conversion)
                impressions = safe_numeric(impressions)
                clicks = safe_numeric(clicks)
                print(f'【DB登録前デバッグ】{row["ブランド"]} 費用:{float(row["費用"])} コンバージョン:{conversion} 表示回数:{impressions} クリック数:{clicks}')
                insert_ad_costs(year_month, row["ブランド"], ad_type, float(row["費用"]), conversion, impressions, clicks)
                print(f'【brand_dfデバッグ】{row["ブランド"]} 件数:{len(brand_df)}')
                print(brand_df[["ブランド","費用","コンバージョン","表示回数","クリック数"]].head(10))
                print(f'  合計: 費用={brand_df["費用"].sum()} コンバージョン={brand_df["コンバージョン"].sum()} 表示回数={brand_df["表示回数"].sum()} クリック数={brand_df["クリック数"].sum()}')
        print(f"{ad_type} {year_month} の費用をDBに登録しました")
    elif fname.startswith('キャンペーン レポート'):
        # 4行目からデータ、キャンペーン名でブランド判定
        encodings = ["cp932", "utf-8-sig", "utf-8"]
        df = None
        for enc in encodings:
            try:
                df = pd.read_csv(csv_path, header=2, dtype=str, encoding=enc, on_bad_lines='skip')
                break
            except UnicodeDecodeError:
                continue
        if df is None:
            print("CSVのエンコーディング判定に失敗しました")
            return
        if 'キャンペーン' not in df.columns:
            print('キャンペーン列が見つかりません')
            print(df.columns)
            return
        if '費用' not in df.columns:
            print('費用列が見つかりません')
            print(df.columns)
            return
        df['ブランド'] = df['キャンペーン'].map(campaign_brand_map)
        df = unify_columns(df)
        #unify_columnsのデバッグ出力
        # ブランドごとに費用を集計（unify_columnsで正規化した「費用」列をsum）
        summary = df.groupby('ブランド')['費用'].sum().reset_index()
        for _, row in summary.iterrows():
            # 対象ブランドのみ処理
            if row['ブランド'] in ["BARBARIAN","BEORMA","Crockett&Jones","PYRENEX","WHITEHOUSE COX"]:
                # ブランドごとのデータフレームを抽出
                brand_df = df[df['ブランド'] == row['ブランド']]
                # コンバージョン・表示回数・クリック数を合計
                conversion = brand_df['コンバージョン'].sum()
                impressions = brand_df['表示回数'].sum()
                clicks = brand_df['クリック数'].sum()
                # DB登録用に数値型へ変換（bytes型対策）
                conversion = safe_numeric(conversion)
                impressions = safe_numeric(impressions)
                clicks = safe_numeric(clicks)
                # 集計結果をDBに登録
                insert_ad_costs(year_month, row['ブランド'], ad_type, float(row['費用']), conversion, impressions, clicks)
    elif fname.startswith('154905_Campaign_'):
        # 4行目からデータ、キャンペーン名でブランド判定
        encodings = ["cp932", "utf-8-sig", "utf-8"]
        df = None
        for enc in encodings:
            try:
                df = pd.read_csv(csv_path, header=0, dtype=str, encoding=enc, on_bad_lines='skip')
                break
            except UnicodeDecodeError:
                continue
        if df is None:
            print("CSVのエンコーディング判定に失敗しました")
            return
        if 'キャンペーン名' not in df.columns:
            print('キャンペーン列が見つかりません')
            print(df.columns)
            return
        if 'コスト' not in df.columns:
            print('費用列が見つかりません')
            print(df.columns)
            return
        df['ブランド'] = df['キャンペーン名'].map(campaign_brand_map)
        df = unify_columns(df)
        # デバッグ: 数値化後の主要指標を表示
        #print('【デバッグ】数値化後のdf（先頭10件）:')
        #print(df[["費用", "コンバージョン", "表示回数", "クリック数"]].head(10))
        summary = df.groupby('ブランド')['コスト'].apply(lambda x: pd.to_numeric(x, errors='coerce').sum()).reset_index()
        for _, row in summary.iterrows():
            if row['ブランド'] in ["BARBARIAN","BEORMA","Crockett&Jones","PYRENEX","WHITEHOUSE COX"]:
                brand_df = df[df['ブランド'] == row['ブランド']]
                conversion = brand_df['コンバージョン'].sum()
                impressions = brand_df['表示回数'].sum()
                clicks = brand_df['クリック数'].sum()
                conversion = safe_numeric(conversion)
                impressions = safe_numeric(impressions)
                clicks = safe_numeric(clicks)
                print(f'【DB登録前デバッグ】{row["ブランド"]} 費用:{float(row["コスト"])} コンバージョン:{conversion} 表示回数:{impressions} クリック数:{clicks}')
                insert_ad_costs(year_month, row['ブランド'], ad_type, float(row['コスト']), conversion, impressions, clicks)
        print(f"{ad_type} {year_month} の費用をDBに登録しました")
    else:
        print('未対応のファイル種別です:', fname)
        return
    # --- 追加: DB全件をエクセル出力 ---
    try:
        conn = sqlite3.connect('advertisement.db')
        df_all = pd.read_sql('SELECT 年月, ブランド, 広告種別, 費用,コンバージョン,表示回数,クリック数 FROM ad_costs', conn)
        conn.close()
        df_all.to_excel('ad_costs集計.xlsx', index=False)
        print('ad_costs集計.xlsx を出力しました')
    except Exception as e:
        print('エクセル出力時にエラー:', e)

if __name__ == "__main__":
    from tkinter import filedialog
    main()