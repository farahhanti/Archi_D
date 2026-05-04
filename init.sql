CREATE TABLE IF NOT EXISTS articles (
    id INT AUTO_INCREMENT PRIMARY KEY,
    article_id VARCHAR(255) UNIQUE,
    source VARCHAR(255),
    title TEXT,
    url TEXT,
    published_at VARCHAR(255),
    content LONGTEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);