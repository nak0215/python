import pandas as pd
import sqlite3
from sklearn.linear_model import LinearRegression
import matplotlib.pyplot as plt

# データ取得
conn = sqlite3.connect('frame.db')
df = pd.read_sql("SELECT 年, 月, 点数 FROM orders", conn)
conn.close()
df['点数'] = pd.to_numeric(df['点数'], errors='coerce')  # ← 追加
df = df.dropna(subset=['点数'])  # ← 追加
df['年月'] = df['年'].astype(str) + '-' + df['月'].astype(str).str.zfill(2)
monthly = df.groupby('年月')['点数'].sum().reset_index()

# 特徴量作成
monthly['idx'] = range(len(monthly))
X = monthly[['idx']]
y = monthly['点数']

# 学習
model = LinearRegression().fit(X, y)

# 予測
next_idx = [[len(monthly)]]
pred = model.predict(next_idx)
print(f"来月の売上点数予測: {int(pred[0])}")

# グラフ
plt.plot(monthly['年月'], y, label='実績')
plt.plot(list(monthly['年月']) + ['予測'], list(y) + [pred[0]], label='予測', linestyle='--')
plt.xticks(rotation=45)
plt.legend()
plt.show()