import sqlite3
import pandas as pd
import matplotlib.pyplot as plt
import numpy as np

# frame.dbから2025年1月～6月のブランド別税抜金額合計を取得
conn_frame = sqlite3.connect('frame.db')
frame_query = '''
SELECT 
  printf('%04d%02d', CAST(年 AS INTEGER), CAST(月 AS INTEGER)) AS 年月,
  ブランド,
  SUM(CAST(REPLACE(税抜金額, ',', '') AS INTEGER)) AS 売上合計
FROM orders
WHERE 年月 BETWEEN '202501' AND '202506'
GROUP BY 年月, ブランド
'''
df_frame = pd.read_sql(frame_query, conn_frame)
conn_frame.close()

# advertisement.dbから2025年1月～6月のブランド別費用合計・コンバージョン合計・表示回数合計・クリック数合計を取得
conn_ad = sqlite3.connect('advertisement.db')
ad_query = '''
SELECT 年月, ブランド, 
       SUM(費用) AS 費用合計,
       SUM(コンバージョン) AS コンバージョン合計,
       SUM(表示回数) AS 表示回数合計,
       SUM(クリック数) AS クリック数合計
FROM ad_costs
WHERE 年月 BETWEEN '202501' AND '202506'
GROUP BY 年月, ブランド
'''
df_ad = pd.read_sql(ad_query, conn_ad)
conn_ad.close()

# 両方をマージ
result = pd.merge(df_frame, df_ad, on=['年月', 'ブランド'], how='outer')
result = result.fillna(0)

# --- ブランド除外 ---
exclude_brands = ['Owen Barry', 'SETTLER', 'WHITEHOUSE COX', 'PYRENEX' , 'McROSTIE', 'その他']
result = result[~result['ブランド'].isin(exclude_brands)]

# 出力
print(result)
result.to_excel('ブランド別_売上_vs_広告費_202501-202506.xlsx', index=False)
print('ブランド別_売上_vs_広告費_202501-202506.xlsx を出力しました')

# --- グラフ化 ---
# 全ブランド・全月の売上/広告費比率を1つの棒グラフで色分け表示（グラフのみWHITEHOUSE COX除外）
plt.figure(figsize=(14, 7))
bar_width = 0.12
months = sorted(result['年月'].unique())
brands = result['ブランド'].unique()
graph_brands = [b for b in brands if b not in ['WHITEHOUSE COX', 'PYRENEX']]
x = np.arange(len(months))
for i, brand in enumerate(graph_brands):
    df_b = result[result['ブランド'] == brand].copy()
    df_b = df_b.set_index('年月').reindex(months).reset_index()
    df_b['売上/広告費'] = df_b.apply(lambda row: row['売上合計'] / row['費用合計'] if row['費用合計'] != 0 else None, axis=1)
    plt.bar(x + i * bar_width, df_b['売上/広告費'], width=bar_width, label=brand)
plt.xlabel('年月')
plt.ylabel('売上合計 / 広告費合計')
plt.title('ブランド別 月別 売上/広告費 比率（2025年1月～6月）')
plt.xticks(x + bar_width * (len(graph_brands)-1)/2, months)
plt.legend()
plt.tight_layout()
plt.savefig('全ブランド_売上_広告費_比率グラフ.png')
plt.show()
print('全ブランド_売上_広告費_比率グラフ.png を出力しました')

# ブランド・月ごとの売上合計と費用合計をエクセル出力（encoding引数を削除）
#pivot = result.pivot_table(index=['ブランド', '年月'], values=['売上合計', '費用合計'], aggfunc='sum').reset_index()
#pivot = pivot.sort_values(['ブランド', '年月'])
#pivot.to_excel('ブランド別_月別_売上合計_費用合計_202501-202506.xlsx', index=False)
#print('ブランド別_月別_売上合計_費用合計_202501-202506.xlsx を出力しました')

# ブランドをメイン、月ごとに横並びの形式でエクセル出力
#pivot2 = result.pivot_table(
#    index='ブランド',
#    columns='年月',
#    values=['売上合計', '費用合計', 'コンバージョン合計', '表示回数合計', 'クリック数合計'],
#    aggfunc='sum'
#)
#pivot2 = pivot2.sort_index()
#pivot2.to_excel('ブランド別_月別_売上合計_費用合計_コンバージョン_表示回数_クリック数_横並び_202501-202506.xlsx')
#print('ブランド別_月別_売上合計_費用合計_コンバージョン_表示回数_クリック数_横並び_202501-202506.xlsx を出力しました')

# ブランド・月ごとの売上合計と費用合計、コンバージョン合計、表示回数合計、クリック数合計をエクセル出力
pivot = result.pivot_table(
    index=['ブランド', '年月'],
    values=['売上合計', '費用合計', 'コンバージョン合計', '表示回数合計', 'クリック数合計'],
    aggfunc='sum'
).reset_index()
pivot = pivot.sort_values(['ブランド', '年月'])

# ブランドごとの合計行を追加
brand_totals = pivot.groupby('ブランド')[['売上合計', '費用合計', 'コンバージョン合計', '表示回数合計', 'クリック数合計']].sum().reset_index()
brand_totals['年月'] = '合計'
pivot_with_total = pd.concat([pivot, brand_totals], ignore_index=True)
pivot_with_total = pivot_with_total.sort_values(['ブランド', '年月'])

pivot_with_total.to_excel('ブランド別_月別_売上合計_費用合計_コンバージョン_表示回数_クリック数_202501-202506.xlsx', index=False)
print('ブランド別_月別_売上合計_費用合計_コンバージョン_表示回数_クリック数_202501-202506.xlsx を出力しました')

