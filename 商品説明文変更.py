import pandas as pd
import re
import sys
from pathlib import Path

# ============================================================
# 設定
# ============================================================
INPUT_COL  = 'PC用商品説明文'
OUTPUT_COL = 'スマートフォン用商品説明文'
IMG_TABLE  = '<table width="100%" border="0" cellspacing="7" cellpadding="0">'

# ============================================================
# 変換処理
# ============================================================
def transform_html(html: str) -> str:
    if not isinstance(html, str) or html.strip() == '':
        return html

    r = html

    # 1. syosai_box2 divラッパー（開始タグ）削除
    r = re.sub(r'<div id="syosai_box2">\s*', '', r)

    # 2. syosai_box2 divラッパー（閉じタグ）削除 ─ </table>直後の</div>
    r = re.sub(r'(</table>)\s*</div>', r'\1', r)

    # 3. <div align="center"> タグ削除（中身は残す）
    r = re.sub(r'<div align="center">\s*', '', r, flags=re.IGNORECASE)
    r = re.sub(r'\s*</div>', '', r, flags=re.IGNORECASE)

    # 4. id="syosai2" のテーブル → 統一フォーマット
    r = re.sub(r'<table\s[^>]*id="syosai2"[^>]*>', IMG_TABLE, r)

    # 5. id="syosai" のテーブル → 統一フォーマット
    r = re.sub(r'<table\s[^>]*id="syosai"[^>]*>', IMG_TABLE, r)

    # 6. id="syosa2i"（表記ゆれ）のテーブル → 統一フォーマット
    r = re.sub(r'<table\s[^>]*id="syosa2i"[^>]*>', IMG_TABLE, r)

    # 7. 画像の固定サイズ属性（width/height）削除
    r = re.sub(r'(<img[^>]+?)\s+width="\d+"(\s+height="\d+")?(\s*/>)', r'\1\3', r)

    # 8. <h2>タグ削除（テキストは残す）
    r = re.sub(r'<h2>([\s\S]*?)</h2>', r'\1', r)

    # 9. 商品テーブル width="800" → width="100%"
    r = re.sub(r'(<table[^>]+?)width="800"', r'\1width="100%"', r)

    # 10. style="font-size:12px" 削除
    r = re.sub(r'\s*style="font-size:12px"', '', r)

    return r

# ============================================================
# メイン処理
# ============================================================
def main():
    # 引数からCSVパスを取得、なければカレントの input.csv を探す
    if len(sys.argv) >= 2:
        input_path = Path(sys.argv[1])
    else:
        input_path = Path('input.csv')

    if not input_path.exists():
        print(f'[ERROR] ファイルが見つかりません: {input_path}')
        sys.exit(1)

    print(f'[INFO] 読み込み中: {input_path}')

    # エンコーディングを自動判定（UTF-8 BOM → UTF-8 → CP932 の順に試行）
    df = None
    for enc in ('utf-8-sig', 'utf-8', 'cp932', 'shift_jis'):
        try:
            df = pd.read_csv(input_path, encoding=enc, dtype=str)
            print(f'[INFO] エンコーディング: {enc}')
            break
        except (UnicodeDecodeError, LookupError):
            continue

    if df is None:
        print('[ERROR] CSVを読み込めませんでした。エンコーディングを確認してください。')
        sys.exit(1)

    print(f'[INFO] 行数: {len(df)}　列数: {len(df.columns)}')

    # 対象列の確認
    if INPUT_COL not in df.columns:
        print(f'[ERROR] 列「{INPUT_COL}」が見つかりません。')
        print(f'        存在する列: {list(df.columns)}')
        sys.exit(1)

    # HTML変換
    print(f'[INFO] 変換中: 「{INPUT_COL}」→「{OUTPUT_COL}」')
    df[INPUT_COL] = df[INPUT_COL].apply(transform_html)

    # 列名変更
    df = df.rename(columns={INPUT_COL: OUTPUT_COL})

    # 出力パス（入力ファイルと同じフォルダに _converted を付けて保存）
    output_path = input_path.parent / (input_path.stem + '_converted.csv')
    df.to_csv(output_path, index=False, encoding='utf-8-sig')

    print(f'[INFO] 完了: {output_path}')
    print(f'       変換行数: {len(df)}')

if __name__ == '__main__':
    main()