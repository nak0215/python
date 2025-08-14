import sqlite3
import pandas as pd

# frame.dbからデータ取得
conn = sqlite3.connect("frame.db")
df1 = pd.read_sql("SELECT 品番, 品名, 税抜金額, 点数, サイズ,ブランド, 年, 月 FROM orders", conn)
conn.close()

# framefukuoka.dbからデータ取得
conn2 = sqlite3.connect("framefukuoka.db")
df2 = pd.read_sql("SELECT 品番, 品名, 税抜金額, 点数,サイズ, ブランド, 年, 月 FROM orders", conn2)
conn2.close()

# 品番の上8桁でまとめる
for df in [df1, df2]:
    if df["品番"].dtype != str:
        df["品番"] = df["品番"].astype(str)
    df["品番8桁"] = df["品番"].str[:8]
    df["税抜金額"] = pd.to_numeric(df["税抜金額"], errors="coerce")
    df["点数"] = pd.to_numeric(df["点数"], errors="coerce")

# 品番8桁・ブランドごとに合算（品名はframe.db優先）
df1_group = df1.groupby(["ブランド", "品番8桁"]).agg({
    "税抜金額": "sum",
    "点数": "sum",
    "品名": lambda x: x.iloc[0]  # frame.dbの品名を優先
}).reset_index()
df2_group = df2.groupby(["ブランド", "品番8桁"]).agg({
    "税抜金額": "sum",
    "点数": "sum"
}).reset_index()

# 品番8桁・ブランドで合算
grouped = pd.merge(df1_group, df2_group, on=["ブランド", "品番8桁"], how="outer", suffixes=("_frame", "_fukuoka"))
grouped["税抜金額"] = grouped["税抜金額_frame"].fillna(0) + grouped["税抜金額_fukuoka"].fillna(0)
grouped["点数"] = grouped["点数_frame"].fillna(0) + grouped["点数_fukuoka"].fillna(0)
grouped["品名"] = grouped["品名"].fillna("")
grouped = grouped[["ブランド", "品番8桁", "品名", "税抜金額", "点数"]]

# 売上で並び替え
grouped = grouped.sort_values("税抜金額", ascending=False).reset_index(drop=True)

# 売上合計と比率、累積比率
total = grouped["税抜金額"].sum()
grouped["売上比率"] = grouped["税抜金額"] / total * 100
grouped["累積比率"] = grouped["売上比率"].cumsum()

# ランク分け
def rank_category(ratio):
    if ratio <= 70:
        return "A"
    elif ratio <= 90:
        return "B"
    else:
        return "C"

grouped["ランク"] = grouped["累積比率"].apply(rank_category)

# BEORMAのみ抽出
grouped_beorma = grouped[grouped["ブランド"] == "Crockett&Jones"]

# 上位100アイテムをCSV出力
grouped_beorma.head(100).to_csv('Crockett&Jones品番8桁_上位100アイテム集計.csv', index=False, encoding='utf-8-sig')
print('Crockett&Jones_品番8桁_上位100アイテム集計.csv を出力しました')


# Crockett&Jonesのサイズごとの売れた数を集計（品名に"SHOE TREE"を含むものを除外）
cj_all = pd.concat([df1, df2], ignore_index=True)
cj_all = cj_all[(cj_all["ブランド"] == "Crockett&Jones") & (~cj_all["品名"].str.contains("SHOE TREE", na=False))]
if "サイズ" in cj_all.columns:
    size_counts = cj_all.groupby("サイズ")["点数"].sum().reset_index()
    size_counts = size_counts.sort_values("点数", ascending=False)
    size_counts.to_csv('Crockett&Jones_サイズ別点数集計.csv', index=False, encoding='utf-8-sig')
    print('Crockett&Jones_サイズ別点数集計.csv を出力しました')
else:
    print('サイズ列が存在しません。')
