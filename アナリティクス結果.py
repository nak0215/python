import sqlite3
import pandas as pd

try:
    conn = sqlite3.connect('advertisement.db')
    df = pd.read_sql(
        'SELECT 年月, ブランド, クリック数, 表示回数, アクティブユーザー, エンゲージセッション数, イベント数, キーイベント FROM analytics ORDER BY ブランド, 年月',
        conn
    )
    conn.close()
    if df.empty:
        print('analyticsテーブルにデータがありません')
    else:
        brands = df['ブランド'].unique()
        months = sorted(df['年月'].unique())
        result = []
        for brand in brands:
            for ym in months:
                # ブランド・年月が存在する場合のみデータを表示
                row = df[(df['ブランド'] == brand) & (df['年月'] == ym)]
                if not row.empty:
                    vals = row.iloc[0][['クリック数', '表示回数', 'アクティブユーザー', 'エンゲージセッション数', 'イベント数', 'キーイベント']].tolist()
                    result.append([ym, brand] + vals)
                else:
                    result.append([ym, brand] + ['']*6)
        out_df = pd.DataFrame(result, columns=['年月', 'ブランド', 'クリック数', '表示回数', 'アクティブユーザー', 'エンゲージセッション数', 'イベント数', 'キーイベント'])
        out_path = 'analytics_ブランド別年月リスト.xlsx'
        out_df.to_excel(out_path, index=False)
        print(f'{out_path} を出力しました')
except Exception as e:
    print('エクセル出力時にエラー:', e)