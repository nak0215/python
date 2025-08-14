CREATE TABLE IF NOT EXISTS analytics (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    年月 TEXT,
    ブランド TEXT,
    クリック数 INTEGER,
    表示回数 INTEGER,
    アクティブユーザー INTEGER,
    エンゲージセッション数 INTEGER,
    イベント数 INTEGER,
    キーイベント INTEGER
);