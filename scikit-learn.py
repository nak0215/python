from sklearn.cluster import KMeans
import matplotlib.pyplot as plt
import numpy as np

# 仮のデータ（例：靴のサイズと価格）
X = np.array([[24, 5000], [25, 5200], [26, 5400], [27, 6000], [28, 6200], [29, 6500]])

# SSEを格納するリスト
sse = []
K = range(1, len(X) + 1)  # クラスタ数は最大でデータ数まで

for k in K:
    kmeans = KMeans(n_clusters=k, random_state=0)
    kmeans.fit(X)
    sse.append(kmeans.inertia_)  # inertia_がSSEに相当

# グラフ描画
plt.plot(K, sse, marker='o')
plt.xlabel('クラスタ数 k')
plt.ylabel('SSE（誤差平方和）')
plt.title('エルボー法による最適クラスタ数の推定')
plt.show()