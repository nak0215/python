import pandas as pd
import sqlite3
import matplotlib.pyplot as plt
import matplotlib
matplotlib.rcParams['font.family'] = 'Meiryo'  # Windowsなら'Meiryo'、Macなら'IPAexGothic'など

# 除外ブランド
exclude_brands = [
    "William Lockie", "PASHMINA", "Anderson & Co", "FILSON", "CANADA GOOSE", "Northern Watters Knitwear"
]

# データ取得（frame.db + framefukuoka.db 合算）
conn = sqlite3.connect('frame.db')
df = pd.read_sql("SELECT ブランド, 年, 月, 税抜金額 FROM orders", conn)
conn.close()

# framefukuoka.dbも追加
try:
    conn_fukuoka = sqlite3.connect('framefukuoka.db')
    df_fukuoka = pd.read_sql("SELECT ブランド, 年, 月, 税抜金額 FROM orders", conn_fukuoka)
    conn_fukuoka.close()
    df = pd.concat([df, df_fukuoka], ignore_index=True)
except Exception as e:
    print('framefukuoka.dbの読込エラー:', e)

# 年・月・金額を数値型に変換
for col in ['年', '月', '税抜金額']:
    df[col] = pd.to_numeric(df[col], errors='coerce')
df = df.dropna(subset=['ブランド', '年', '月', '税抜金額'])

# 除外ブランドを除く
df = df[~df['ブランド'].isin(exclude_brands)]

# 年月列を作成
df['年月'] = df['年'].astype(int).astype(str) + '-' + df['月'].astype(int).astype(str).str.zfill(2)

# ブランド・年月ごとに売上集計
pivot = df.groupby(['ブランド', '年月'])['税抜金額'].sum().reset_index()
pivot = pivot.pivot(index='年月', columns='ブランド', values='税抜金額').fillna(0)

# グラフ化
pivot.plot(figsize=(12,6))
plt.title('ブランド別・月別売上推移（主要ブランドのみ）')
plt.xlabel('年月')
plt.ylabel('売上金額（税抜）')
plt.xticks(rotation=45)
plt.legend(title='ブランド')
plt.tight_layout()
plt.ticklabel_format(style='plain', axis='y')  # ← 追加：y軸を実数表記に
plt.show()

# === ブランド別の売上推移グラフ（金額＋点数：2軸） ===
def plot_brand_sales_and_count(brand_name):
    # 金額集計
    df_brand = df[df['ブランド'] == brand_name].copy()
    # === Crockett&JonesのみSHOE TREE除外 ===
    if brand_name == 'Crockett&Jones':
        # 品名列を取得（ordersテーブルから再取得）
        conn = sqlite3.connect('frame.db')
        df_name = pd.read_sql("SELECT ブランド, 年, 月, 税抜金額, 品名 FROM orders WHERE ブランド=?", conn, params=(brand_name,))
        conn.close()
        try:
            conn_fukuoka = sqlite3.connect('framefukuoka.db')
            df_name_fukuoka = pd.read_sql("SELECT ブランド, 年, 月, 税抜金額, 品名 FROM orders WHERE ブランド=?", conn_fukuoka, params=(brand_name,))
            conn_fukuoka.close()
            df_name = pd.concat([df_name, df_name_fukuoka], ignore_index=True)
        except Exception as e:
            print('framefukuoka.dbの品名読込エラー:', e)
        for col in ['年', '月', '税抜金額']:
            df_name[col] = pd.to_numeric(df_name[col], errors='coerce')
        df_name = df_name.dropna(subset=['年', '月', '税抜金額'])
        df_name['年月'] = df_name['年'].astype(int).astype(str) + '-' + df_name['月'].astype(int).astype(str).str.zfill(2)
        # "SHOE TREE"を含む行を除外
        df_name = df_name[~df_name['品名'].str.contains('SHOE TREE', na=False)]
        df_brand = df_name[['ブランド', '年月', '税抜金額']].copy()
    if df_brand.empty:
        print(f'{brand_name}のデータがありません')
        return
    brand_pivot = df_brand.groupby('年月')['税抜金額'].sum().reset_index()
    # 点数データ取得
    conn = sqlite3.connect('frame.db')
    df_point = pd.read_sql(f"SELECT ブランド, 年, 月, 点数, 品名 FROM orders WHERE ブランド=?", conn, params=(brand_name,))
    conn.close()
    try:
        conn_fukuoka = sqlite3.connect('framefukuoka.db')
        df_point_fukuoka = pd.read_sql(f"SELECT ブランド, 年, 月, 点数, 品名 FROM orders WHERE ブランド=?", conn_fukuoka, params=(brand_name,))
        conn_fukuoka.close()
        df_point = pd.concat([df_point, df_point_fukuoka], ignore_index=True)
    except Exception as e:
        print('framefukuoka.dbの点数読込エラー:', e)
    for col in ['年', '月', '点数']:
        df_point[col] = pd.to_numeric(df_point[col], errors='coerce')
    df_point = df_point.dropna(subset=['年', '月', '点数'])
    df_point['年月'] = df_point['年'].astype(int).astype(str) + '-' + df_point['月'].astype(int).astype(str).str.zfill(2)
    # === Crockett&JonesのみSHOE TREE除外 ===
    if brand_name == 'Crockett&Jones' and '品名' in df_point.columns:
        df_point = df_point[~df_point['品名'].str.contains('SHOE TREE', na=False)]
    point_pivot = df_point.groupby('年月')['点数'].sum().reset_index()
    # グラフ描画（点数を右軸でプロット）
    fig, ax1 = plt.subplots(figsize=(12,6))
    ax1.plot(brand_pivot['年月'], brand_pivot['税抜金額'], marker='o', label=f'{brand_name} 売上金額', color='b')
    ax1.set_xlabel('年月')
    ax1.set_ylabel('売上金額（税抜）', color='b')
    ax1.tick_params(axis='y', labelcolor='b')
    ax1.ticklabel_format(style='plain', axis='y')
    # x軸ラベル間引き＋フォントサイズ調整
    labels = brand_pivot['年月']
    n = max(1, len(labels)//20)  # 15個程度に間引き
    ax1.set_xticks(labels[::n])
    ax1.set_xticklabels(labels[::n], rotation=45, ha='right', fontsize=9)
    ax2 = ax1.twinx()
    ax2.plot(point_pivot['年月'], point_pivot['点数'], linestyle='--', marker='x', color='orange', label=f'{brand_name} 点数')
    ax2.set_ylabel('点数', color='orange')
    ax2.tick_params(axis='y', labelcolor='orange')
    plt.title(f'{brand_name} 月別売上推移（金額＋点数）')
    fig.tight_layout()
    fig.legend(loc='upper left', bbox_to_anchor=(0.1,0.9))
    plt.subplots_adjust(bottom=0.18)  # x軸ラベルの余白を広げる
    plt.show()

# === ここからブランド指定でグラフ出力 ===
if __name__ == '__main__':
    # 主要ブランドリスト
    brand_list = sorted(df['ブランド'].unique())
    print('ブランド一覧:', brand_list)
    # 例: BEORMA, WHITEHOUSE COX, PYRENEX など
    # brand_name = input('グラフを描画するブランド名を入力してください: ')
    # plot_brand_sales_and_count(brand_name)
    # 複数ブランド一括描画例（必要に応じてコメントアウト）
    for brand_name in ['BEORMA', 'Crockett&Jones']:
        plot_brand_sales_and_count(brand_name)