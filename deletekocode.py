import sqlite3
conn = sqlite3.connect('advertisement.db')
conn.execute(
    "DELETE FROM ad_costs WHERE 年月='202501' AND 広告種別='google広告(ランディング)' AND ブランド IN ('BARBARIAN','BEORMA','Crockett&Jones','PYRENEX','WHITEHOUSE COX')"
)
conn.commit()
conn.close()
print('削除完了')