import sqlite3
import pandas as pd


def download_sales_summaryall(start_yyyymm, end_yyyymm):
    """
    start_yyyymm, end_yyyymm: 例 '202401', '202407' のような6桁文字列
    """
    db_tables = [
        ("frame.db", "orders", "FRAME_WEB"),
        ("framefukuoka.db", "orders", "FRAME福岡"),
        ("framefukuoka.db", "aoyama_orders", "FRAME青山"),
    ]
    writer = pd.ExcelWriter("ブランド別_売上点数金額集計.xlsx", engine="openpyxl")
    for db, table, sheet in db_tables:
        try:
            conn = sqlite3.connect(db)
            df = pd.read_sql(f'SELECT * FROM {table}', conn)
            conn.close()
            # 年月列の判定
            if "年" in df.columns and "月" in df.columns:
                df["年月"] = df["年"].astype(str).str.zfill(4) + df["月"].astype(str).str.zfill(2)
                df = df[(df["年月"] >= start_yyyymm) & (df["年月"] <= end_yyyymm)]
            if "ブランド" in df.columns and "点数" in df.columns and ("税込金額" in df.columns or "金額" in df.columns):
                # 金額列名の統一
                if "税込金額" in df.columns:
                    df["金額"] = pd.to_numeric(df["税込金額"], errors="coerce").fillna(0)
                else:
                    df["金額"] = pd.to_numeric(df["金額"], errors="coerce").fillna(0)
                df["点数"] = pd.to_numeric(df["点数"], errors="coerce").fillna(0)
                # 月ごと・ブランドごとに集計
                if "年月" in df.columns:
                    summary = df.groupby(["年月", "ブランド"]).agg({"点数": "sum", "金額": "sum"}).reset_index()
                else:
                    summary = df.groupby(["ブランド"]).agg({"点数": "sum", "金額": "sum"}).reset_index()
                summary.to_excel(writer, sheet_name=sheet, index=False)
            else:
                pd.DataFrame().to_excel(writer, sheet_name=sheet)
        except Exception as e:
            print(f"{db} {table} 読込エラー: {e}")
            pd.DataFrame().to_excel(writer, sheet_name=sheet)
    writer.close()
    print("ブランド別_売上点数金額集計.xlsx を出力しました")

if __name__ == "__main__":
    # 例: 202401～202407
    download_sales_summaryall('202401', '202407')
