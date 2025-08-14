import sqlite3
import pandas as pd
import matplotlib.pyplot as plt
import numpy as np



# advertisement.dbのad_costsテーブルから年月の最小・最大を取得
conn_ad = sqlite3.connect('advertisement.db')
minmax_query = 'SELECT MIN(年月) as min_ym, MAX(年月) as max_ym FROM ad_costs'
minmax = pd.read_sql(minmax_query, conn_ad)
min_ym = minmax['min_ym'][0]
max_ym = minmax['max_ym'][0]

# frame.dbから該当年月範囲のブランド別税抜金額合計を取得
conn_frame = sqlite3.connect('frame.db')
frame_query = f'''
SELECT 
  printf('%04d%02d', CAST(年 AS INTEGER), CAST(月 AS INTEGER)) AS 年月,
  ブランド,
  SUM(CAST(REPLACE(税抜金額, ',', '') AS INTEGER)) AS 売上合計
FROM orders
WHERE 年月 BETWEEN '{min_ym}' AND '{max_ym}'
GROUP BY 年月, ブランド
'''
df_frame = pd.read_sql(frame_query, conn_frame)
conn_frame.close()

# advertisement.dbから該当年月範囲のブランド別・広告種別ごとの費用合計・コンバージョン合計・表示回数合計・クリック数合計を取得
ad_query = f'''
SELECT 年月, ブランド, 広告種別,
       SUM(費用) AS 費用合計,
       SUM(コンバージョン) AS コンバージョン合計,
       SUM(表示回数) AS 表示回数合計,
       SUM(クリック数) AS クリック数合計
FROM ad_costs
WHERE 年月 BETWEEN '{min_ym}' AND '{max_ym}'
GROUP BY 年月, ブランド, 広告種別
'''
df_ad = pd.read_sql(ad_query, conn_ad)
conn_ad.close()



# 広告種別を「Yahoo広告」と「google広告系（google広告＋google広告(ランディング)）」でまとめる
df_ad['広告種別'] = df_ad['広告種別'].fillna('その他')
df_ad['広告種別まとめ'] = df_ad['広告種別'].replace({
    'google広告': 'google広告系',
    'google広告(ランディング)': 'google広告系',
    'Yahoo広告': 'Yahoo広告'
})

ad_types = ['Yahoo広告', 'google広告系']

# 広告種別まとめごとにデータを分けてマージ
result_list = []
for ad_type in ad_types:
    df_ad_type = df_ad[df_ad['広告種別まとめ'] == ad_type].copy()
    # 広告種別列を統一名に
    df_ad_type['広告種別まとめ'] = ad_type
    # google広告系は合算される
    merged = pd.merge(df_frame, df_ad_type.groupby(['年月', 'ブランド', '広告種別まとめ'], as_index=False).sum(numeric_only=True), on=['年月', 'ブランド'], how='outer')
    merged['広告種別まとめ'] = ad_type
    result_list.append(merged)

# すべて結合
result = pd.concat(result_list, ignore_index=True)
result = result.fillna(0)


# --- ブランド除外 ---
exclude_brands = ['Owen Barry', 'SETTLER', 'WHITEHOUSE COX',  'McROSTIE', 'その他']
result = result[~result['ブランド'].isin(exclude_brands)]





# 広告種別まとめごとに分けて（google広告系→Yahoo広告の順）出力
adtype_order = ['google広告系', 'Yahoo広告']
result['広告種別まとめ'] = pd.Categorical(result['広告種別まとめ'], categories=adtype_order, ordered=True)
result = result.sort_values(['広告種別まとめ', 'ブランド', '年月'])


dfs = []
for adtype in adtype_order:
    group = result[result['広告種別まとめ'] == adtype].copy()
    # 月・ブランドごとの集計
    pivot = group.pivot_table(
        index=['ブランド', '年月'],
        values=['売上合計', '費用合計', 'コンバージョン合計', '表示回数合計', 'クリック数合計'],
        aggfunc='sum'
    ).reset_index()
    pivot = pivot.sort_values(['ブランド', '年月'])
    # ブランドごとに合計行を挿入
    for brand, brand_group in pivot.groupby('ブランド', sort=False):
        # 1行目だけ広告種別まとめ・ブランド名を表示、それ以降は空欄
        first = True
        for _, row in brand_group.iterrows():
            row_out = [adtype if first else '', brand if first else '', row['年月'], row['売上合計'], row['費用合計'], row['コンバージョン合計'], row['表示回数合計'], row['クリック数合計']]
            dfs.append(row_out)
            first = False
        # 合計行
        sum_vals = brand_group[['売上合計', '費用合計', 'コンバージョン合計', '表示回数合計', 'クリック数合計']].sum()
        sum_row = ['', '', '合計', sum_vals['売上合計'], sum_vals['費用合計'], sum_vals['コンバージョン合計'], sum_vals['表示回数合計'], sum_vals['クリック数合計']]
        dfs.append(sum_row)
        # 空白行
        blank_row = [''] * 8
        dfs.append(blank_row)

# DataFrame化
columns = ['広告種別まとめ', 'ブランド', '年月', '売上合計', '費用合計', 'コンバージョン合計', '表示回数合計', 'クリック数合計']
pivot_with_blank = pd.DataFrame(dfs, columns=columns)
# Excelへ出力
fname = f'広告種別広告費_{min_ym}-{max_ym}.xlsx'
pivot_with_blank.to_excel(fname, index=False)
print(f'{fname} を出力しました')
