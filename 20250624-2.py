import pandas as pd
import sqlite3
from sklearn.cluster import KMeans
import matplotlib.pyplot as plt

# データ取得（年・月も取得）
conn = sqlite3.connect('frame.db')
df = pd.read_sql("SELECT 受注№, 年齢, 性別, 税抜金額, 年, 月 FROM orders", conn)
conn.close()

# 年・月を数値型に変換（ここを追加）
df['年'] = pd.to_numeric(df['年'], errors='coerce')
df['月'] = pd.to_numeric(df['月'], errors='coerce')

# 期間で絞り込み（例：2023年1月～2024年12月）
df = df[(df['年'] >= 2015) & (df['年'] <= 2015)]

# 必要なら月も指定
# df = df[(df['年'] > 2023) | ((df['年'] == 2023) & (df['月'] >= 1))]
# df = df[(df['年'] < 2024) | ((df['年'] == 2024) & (df['月'] <= 12))]

# 顧客ごとに集計
customer = df.groupby('受注№').agg({
    '年齢': 'first',
    '性別': 'first',
    '税抜金額': 'sum'
}).reset_index()

# 年齢・金額を数値型に変換
customer['年齢'] = pd.to_numeric(customer['年齢'], errors='coerce')
customer['税抜金額'] = pd.to_numeric(customer['税抜金額'], errors='coerce')

# 年齢・金額がNaNの行を除外
customer = customer.dropna(subset=['年齢', '税抜金額'])

# 外れ値除去（例：年齢10～90歳、金額0～100万円）
customer = customer[(customer['年齢'] > 10) & (customer['年齢'] < 90)]
customer = customer[(customer['税抜金額'] > 0) & (customer['税抜金額'] < 1000000)]

# 性別を数値化
customer['性別'] = customer['性別'].map({'M': 0, 'RM': 0, 'L': 1, 'RL': 1}).fillna(-1)

# クラスタリング
X = customer[['年齢', '性別', '税抜金額']].fillna(0)
kmeans = KMeans(n_clusters=3, random_state=0).fit(X)
customer['cluster'] = kmeans.labels_

# 可視化
plt.scatter(customer['年齢'], customer['税抜金額'], c=customer['cluster'])
plt.xlabel('年齢')
plt.ylabel('合計金額（円）')
plt.title('顧客クラスタリング')
plt.ticklabel_format(style='plain', axis='y')  # ← 追加：金額を指数表記でなく普通の数値で表示
plt.show()