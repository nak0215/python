import pandas as pd
import sqlite3
import matplotlib.pyplot as plt
import matplotlib.font_manager as fm
import os

# 日本語フォント設定（Windows用）
def set_japanese_font():
    font_paths = [
        'C:/Windows/Fonts/meiryo.ttc',
        'C:/Windows/Fonts/msgothic.ttc',
        'C:/Windows/Fonts/YuGothM.ttc',
    ]
    for font_path in font_paths:
        if os.path.exists(font_path):
            plt.rcParams['font.family'] = fm.FontProperties(fname=font_path).get_name()
            break
    plt.rcParams['axes.unicode_minus'] = False

set_japanese_font()

# DBパス取得
DBS = ['frame.db', 'framefukuoka.db']
def get_db_path(db_filename):
    c_path = os.path.join('C:/Griffin Dropbox/Harada Tetsuro/nakashima/DB', db_filename)
    d_path = os.path.join('D:/Griffin Dropbox/Harada Tetsuro/nakashima/DB', db_filename)
    if os.path.exists(c_path):
        return c_path
    elif os.path.exists(d_path):
        return d_path
    else:
        return db_filename

# データ読込（frame.db, framefukuoka.db 合算）
def load_orders():
    dfs = []
    for db in DBS:
        db_path = get_db_path(db)
        if os.path.exists(db_path):
            with sqlite3.connect(db_path) as conn:
                try:
                    df = pd.read_sql('SELECT * FROM orders', conn)
                    dfs.append(df)
                except Exception as e:
                    print(f"{db} 読込エラー: {e}")
    if dfs:
        return pd.concat(dfs, ignore_index=True)
    else:
        raise Exception('ordersテーブルが見つかりません')

def main():
    df = load_orders()
    # BEORMAのみ抽出
    df = df[df['ブランド'] == 'BEORMA'].copy()
    # 品番上4桁抽出
    df['品番4'] = df['品番'].astype(str).str[:4]
    # 年月キー
    df['年'] = pd.to_numeric(df['年'], errors='coerce')
    df['月'] = pd.to_numeric(df['月'], errors='coerce')
    df = df.dropna(subset=['年', '月'])
    df['年月'] = df['年'].astype(int).astype(str) + '/' + df['月'].astype(int).astype(str).str.zfill(2)
    # 点数型変換
    df['点数'] = pd.to_numeric(df['点数'], errors='coerce').fillna(0).astype(int)
    # 7111, 7112, 7113のみ
    df = df[df['品番4'].isin(['7111', '7112', '7113'])]
    # カテゴリ名付与
    category_map = {'7111': '革小物', '7112': 'バッグ', '7113': 'ベルト'}
    df['カテゴリ'] = df['品番4'].map(category_map)
    # 月別集計
    summary = df.groupby(['年月', 'カテゴリ'])['点数'].sum().reset_index()
    # ピボット
    pivot = summary.pivot(index='年月', columns='カテゴリ', values='点数').fillna(0).astype(int)
    # 月順にソート
    pivot = pivot.sort_index()
    # グラフ描画
    plt.figure(figsize=(10,6))
    for cat in ['革小物', 'バッグ', 'ベルト']:
        if cat in pivot.columns:
            plt.plot(pivot.index, pivot[cat], marker='o', label=cat)
    plt.title('BEORMA 品番上4桁ごとの月別点数推移')
    plt.xlabel('年月')
    plt.ylabel('点数')
    plt.legend()
    plt.grid(True, linestyle='--', alpha=0.5)
    plt.tight_layout()
    plt.xticks(rotation=45)
    plt.savefig('BEORMA_品番4桁_点数推移.png', dpi=200)
    plt.show()
    # CSVも出力
    pivot.to_csv('BEORMA_品番4桁_点数推移.csv', encoding='utf-8-sig')
    print('グラフ画像・CSVを出力しました')

if __name__ == '__main__':
    main()
