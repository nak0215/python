import sqlite3
import pandas as pd

            # DBファイルのパス
db_path = "advertisement.db"

# 更新したい品番CDとカテゴリ
hinban_cd = "202509"
category = "202508"

# データベース接続とUPDATE実行
conn = sqlite3.connect(db_path)
cur = conn.cursor()


# 年月が202509のデータを202508に書き換え
sql = "UPDATE ad_costs SET 年月 = ? WHERE 年月 = ?"
cur.execute(sql, (category, hinban_cd))
conn.commit()

# ad_costsテーブル全体を取得
df = pd.read_sql_query("SELECT * FROM ad_costs", conn)

# エクセルに書き出し
df.to_excel("kokou_export.xlsx", index=False)

conn.close()

print("更新・エクスポート完了")