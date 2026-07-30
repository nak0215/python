import tkinter as tk
import random
import csv

class LotteryApp:
    def __init__(self, root):
        self.root = root
        self.root.title("くじ引きシステム")

        self.max_count = 0
        self.current_index = 0
        self.mode = "draw"

        self.results = []
        self.final_inputs = []

        # UI
        self.label = tk.Label(root, text="最大くじ数を入力（例：100）")
        self.label.pack()

        self.entry = tk.Entry(root, font=("Arial", 20))
        self.entry.pack()

        self.button = tk.Button(root, text="決定", command=self.set_max)
        self.button.pack()

        # ★ 抽選番号を大きく中央表示 ★
        self.random_label = tk.Label(
            root, text="", font=("Arial", 48, "bold"), fg="blue"
        )
        self.random_label.pack(pady=20)

        self.output = tk.Label(root, text="", font=("Arial", 16))
        self.output.pack()

        root.bind("<Return>", lambda event: self.button.invoke())

    def set_max(self):
        if self.mode == "draw":
            try:
                self.max_count = int(self.entry.get())
                if not (1 <= self.max_count <= 500):
                    raise ValueError
            except:
                self.output.config(text="1〜500 の数字を入力してください")
                return

            self.results = []
            self.current_index = 0

            # ★ 重複なし抽選番号リストを作成 ★
            self.random_list = list(range(1, self.max_count + 1))
            random.shuffle(self.random_list)

            # 桁数
            self.digits = len(str(self.max_count))

            self.label.config(text="3桁の数字を入力してください")
            self.entry.delete(0, tk.END)
            self.button.config(text="抽選", command=self.draw_lottery)
            self.output.config(text=f"1 / {self.max_count} 回目")

        elif self.mode == "input":
            value = self.entry.get()
            if not value.isdigit():
                self.output.config(text="数字を入力してください")
                return

            self.final_inputs.append(value)
            self.current_index += 1

            if self.current_index >= self.max_count:
                self.finish()
                return

            self.entry.delete(0, tk.END)
            self.output.config(text=f"{self.current_index+1} 番の数字を入力")

    def draw_lottery(self):
        value = self.entry.get()
        if not (value.isdigit() and len(value) == 3):
            self.output.config(text="3桁の数字を入力してください")
            return

        # ★ 重複なし抽選番号を取得 ★
        rand_num = self.random_list[self.current_index]
        formatted = str(rand_num).zfill(self.digits)

        # ★ 大きく中央に表示 ★
        self.random_label.config(text=formatted)

        # 保存
        self.results.append((value, rand_num))
        self.current_index += 1

        if self.current_index >= self.max_count:
            self.mode = "input"
            self.current_index = 0
            self.label.config(text="1番の数字を入力してください")
            self.entry.delete(0, tk.END)
            self.button.config(text="保存", command=self.set_max)
            self.output.config(text="1 番の数字を入力")
            return

        self.entry.delete(0, tk.END)
        self.output.config(text=f"{self.current_index+1} / {self.max_count} 回目")

    def finish(self):
        self.label.config(text="完了しました！")
        self.entry.destroy()
        self.button.destroy()

        # ★ CSV 保存 ★
        with open("results.csv", "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["番号", "入力3桁", "抽選番号", "最終入力"])
            for i, ((v, r), f2) in enumerate(zip(self.results, self.final_inputs), 1):
                writer.writerow([i, v, r, f2])

        # 結果表示
        text = "【抽選結果を results.csv に保存しました】\n"
        self.output.config(text=text)


root = tk.Tk()
app = LotteryApp(root)
root.mainloop()
