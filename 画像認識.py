from PIL import Image
import pytesseract

# 1. 読み込みたい画像のパス
image_path = "sample.jpg"

# 2. 画像を開く
img = Image.open(image_path)

# 3. OCRで文字認識
text = pytesseract.image_to_string(img, lang='eng')  # lang='jpn' なら日本語対応
print(text)
