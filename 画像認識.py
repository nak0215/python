import os
import pytesseract
from PIL import Image
import pdf2image

maru_map = {
    '①': '1', '②': '2', '③': '3', '④': '4', '⑤': '5',
    '⑥': '6', '⑦': '7', '⑧': '8', '⑨': '9', '⑩': '10'
}
def replace_maru_numbers(text):
    for maru, num in maru_map.items():
        text = text.replace(maru, num)
    return text


# Tesseractの実行ファイルパス
pytesseract.pytesseract.tesseract_cmd = r"C:\Program Files\Tesseract-OCR\tesseract.exe"


# tessdataの場所を指定
os.environ['TESSDATA_PREFIX'] = r"C:\Program Files\Tesseract-OCR\tessdata"

# PDF → 画像変換
pages = pdf2image.convert_from_path("20250722.pdf", dpi=300)

# OCR
for page_num, page in enumerate(pages, start=1):
    text = replace_maru_numbers(pytesseract.image_to_string(page, lang='jpn'))
    print(f"--- Page {page_num} ---")
    print(text)
