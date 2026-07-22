import os
import pytesseract
from PIL import Image
import pdf2image

# ======== 設定 ========
# Tesseract実行ファイルのパス（Windows用）
pytesseract.pytesseract.tesseract_cmd = r"C:\Program Files\Tesseract-OCR\tesseract.exe"
# tessdataの場所（日本語データを置いたフォルダ）
os.environ['TESSDATA_PREFIX'] = r"C:\Program Files\Tesseract-OCR\tessdata"

# PDFファイルパス
pdf_path = "2025年08月03日11時30分01秒.pdf"

# 丸数字 → 通常数字の変換マッピング
maru_map = {
    '①': '1', '②': '2', '③': '3', '④': '4', '⑤': '5',
    '⑥': '6', '⑦': '7', '⑧': '8', '⑨': '9', '⑩': '10'
}

def replace_maru_numbers(text):
    """丸数字を通常数字に変換"""
    for maru, num in maru_map.items():
        text = text.replace(maru, num)
    return text

# ======== PDF → 画像変換 ========
pages = pdf2image.convert_from_path(pdf_path, dpi=300)

for page_num, page in enumerate(pages, start=1):
    print(f"=== Page {page_num} ===")

    # 1. 数字専用OCR
    number_config = r'--oem 3 --psm 6 -c tessedit_char_whitelist=0123456789'
    number_text = pytesseract.image_to_string(page, config=number_config)
    number_text = replace_maru_numbers(number_text)  # 丸数字変換

    # 2. 通常OCR（日本語＋英語）
    text_text = pytesseract.image_to_string(page, lang='jpn+eng')

    # 出力
    print("[数字OCR]")
    print(number_text.strip())

    print("[文字OCR]")
    print(text_text.strip())
