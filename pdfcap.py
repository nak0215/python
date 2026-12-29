from pathlib import Path
import pymupdf

# PDFファイル
pdf_path = Path(r"C:\PDF\sample.pdf")

# TXTファイルの保存先
txt_path = pdf_path.with_suffix(".txt")

# 日本語OCRのデータフォルダ
tessdata_path = r"C:\Program Files\Tesseract-OCR\tessdata"

with pymupdf.open(pdf_path) as doc:

    with open(txt_path, "w", encoding="utf-8") as f:

        for i, page in enumerate(doc, start=1):

            print(f"{i}/{len(doc)}ページを処理中")

            # OCR処理
            tp = page.get_textpage_ocr(
                language="jpn+eng",
                dpi=300,
                full=True,
                tessdata=tessdata_path
            )

            # テキストを抽出
            text = page.get_text(
                "text",
                textpage=tp,
                sort=True
            )

            # TXTに保存
            f.write(f"===== {i}ページ =====\n")
            f.write(text)
            f.write("\n\n")

print("完了しました")
print(txt_path)