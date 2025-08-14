def export_analytics_by_month(year_month):
    """
    指定した年月(yyyymm)でブランドごとにまとめたエクセルファイルを出力する
    出力ファイル名: analytics_ブランド別集計_yyyymm.xlsx
    """
    try:
        conn = sqlite3.connect('advertisement.db')
        df = pd.read_sql('SELECT 年月, ブランド, クリック数, 表示回数, アクティブユーザー, エンゲージセッション数, イベント数, キーイベント FROM analytics WHERE 年月=?', conn, params=(year_month,))
        conn.close()
        if df.empty:
            print(f'{year_month} のデータがありません')
            return
        # ブランドごとにまとめて出力
        out_path = f'analytics_ブランド別集計_{year_month}.xlsx'
        df.to_excel(out_path, index=False)
        print(f'{out_path} を出力しました')
    except Exception as e:
        print('エクセル出力時にエラー:', e)
import pandas as pd
import sqlite3
import re
import os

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
    m = re.match(r"/products/detail/(\d+)", landing)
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
    m2 = re.match(r"/products/list\?category_id=(\d+)", landing)
    if m2:
        cat_id = int(m2.group(1))
        for brand, id_list in brand_category_map.items():
            if cat_id in id_list:
                return brand
    return "その他"


# analyticsテーブル用: 指定カラムを年月・ブランドごとにinsert
def insert_analytics(year_month, brand, click, impression, active_user, engaged_session, event_count, key_event):
    conn = sqlite3.connect('advertisement.db')
    cur = conn.cursor()
    # 既存データがあるか確認
    cur.execute('SELECT id FROM analytics WHERE 年月=? AND ブランド=?', (year_month, brand))
    row = cur.fetchone()
    if row:
        # 既存レコードがあればUPDATE
        cur.execute(
            'UPDATE analytics SET クリック数=?, 表示回数=?, アクティブユーザー=?, エンゲージセッション数=?, イベント数=?, キーイベント=? WHERE id=?',
            (click, impression, active_user, engaged_session, event_count, key_event, row[0])
        )
    else:
        # なければINSERT
        cur.execute(
            'INSERT INTO analytics (年月, ブランド, クリック数, 表示回数, アクティブユーザー, エンゲージセッション数, イベント数, キーイベント) VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
            (year_month, brand, click, impression, active_user, engaged_session, event_count, key_event)
        )
    conn.commit()
    conn.close()


def main():
    # CSV読込（3行目をヘッダーとして、エンコーディング自動判定）
    csv_path = filedialog.askopenfilename(title="CSVファイルを選択", filetypes=[("CSV Files", "*.csv")])
    if not csv_path:
        print("キャンセルされました")
        return
    fname = os.path.basename(csv_path)
    # ファイル名で広告種別・年月抽出
    # ファイル名から年月(yyyymm)を抽出
    m = re.search(r'(\d{6})', fname)
    year_month = m.group(1) if m else None
    if not year_month:
        print('年月がファイル名から抽出できません:', fname)
        return
    # Google_オーガニック検索レポート_ランディング_ページ_+_クエリ文字列専用処理
    if fname.startswith('Google_オーガニック検索レポート_ランディング_ページ_+_クエリ文字列'):
        encodings = ["cp932", "utf-8-sig", "utf-8"]
        df = None
        for enc in encodings:
            try:
                df = pd.read_csv(csv_path, header=9, dtype=str, encoding=enc, on_bad_lines='skip')
                break
            except UnicodeDecodeError:
                continue
        if df is None:
            print("CSVのエンコーディング判定に失敗しました")
            return
        # 必要なカラム名
        required_cols = [
            'Google のオーガニック検索のクリック数',
            'Google のオーガニック検索の表示回数',
            'アクティブ ユーザー',
            'エンゲージのあったセッション数',
            'イベント数',
            'キーイベント'
        ]
        for col in required_cols:
            if col not in df.columns:
                print(f'カラムが見つかりません: {col}')
                print(df.columns)
                return
        # ブランド判定（例: ランディングページURLから判定する場合は既存ロジックを流用）
        db_path = "product.db"
        conn = sqlite3.connect(db_path)
        df["ブランド"] = df.iloc[:,0].apply(lambda x: get_brand_from_landing(str(x), conn))
        conn.close()
        # ブランド判定済みデータをエクセル出力
        try:
            out_brand_path = f"analytics_ブランド判定済み_{year_month}.xlsx"
            df.to_excel(out_brand_path, index=False)
            print(f"ブランド判定済みデータを {out_brand_path} に出力しました")
        except Exception as e:
            print('ブランド判定済みデータのエクセル出力時にエラー:', e)

        # 集計: ブランドごとに各指標の合計
        summary = df.groupby("ブランド")[required_cols].apply(lambda x: x.apply(pd.to_numeric, errors='coerce').sum()).reset_index()
        # DB登録: ブランドごとにinsert_analytics
        for _, row in summary.iterrows():
            insert_analytics(
                year_month,
                row["ブランド"],
                row['Google のオーガニック検索のクリック数'],
                row['Google のオーガニック検索の表示回数'],
                row['アクティブ ユーザー'],
                row['エンゲージのあったセッション数'],
                row['イベント数'],
                row['キーイベント']
            )
        print(f"analyticsテーブルに{year_month}分を登録しました")
    else:
        print('未対応のファイル種別です:', fname)
        return
    # --- 追加: DB全件をエクセル出力 ---
    try:
        conn = sqlite3.connect('advertisement.db')
        df_all = pd.read_sql('SELECT 年月, ブランド, クリック数, 表示回数, アクティブユーザー, エンゲージセッション数, イベント数, キーイベント FROM analytics', conn)
        conn.close()
        df_all.to_excel('analytics集計.xlsx', index=False)
        print('analytics集計.xlsx を出力しました')
    except Exception as e:
        print('エクセル出力時にエラー:', e)

if __name__ == "__main__":
    from tkinter import filedialog
    main()