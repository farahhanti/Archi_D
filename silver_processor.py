import json
import os
import re
import hashlib
import unicodedata
import mysql.connector
from datetime import datetime
from bs4 import BeautifulSoup
from langdetect import detect, DetectorFactory
from minio_client import save_to_minio

DetectorFactory.seed = 0

BRONZE_DIR = "bronze"
SILVER_DIR = "silver"
os.makedirs(SILVER_DIR, exist_ok=True)

# ── MySQL ──────────────────────────────────────────────────
db = mysql.connector.connect(
    host="127.0.0.1",
    user="root",
    password="root",
    database="news_db"
)
cursor = db.cursor()

cursor.execute("""
    CREATE TABLE IF NOT EXISTS articles_silver (
        id              INT AUTO_INCREMENT PRIMARY KEY,
        article_id      VARCHAR(255) UNIQUE,
        dedup_key       VARCHAR(255),
        source          VARCHAR(255),
        title           TEXT,
        url             TEXT,
        published_at    DATETIME,
        content_clean   LONGTEXT,
        language        VARCHAR(10),
        word_count      INT,
        quality_score   FLOAT,
        quality_errors  TEXT,
        created_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )
""")
db.commit()
print("✅ Table articles_silver prête\n")


# ══════════════════════════════════════════════════════════
#  NETTOYAGE / NORMALISATION
# ══════════════════════════════════════════════════════════

def clean_html(text: str) -> str:
    if not text:
        return ""
    return BeautifulSoup(text, "html.parser").get_text(separator=" ")


def remove_urls(text: str) -> str:
    if not text:
        return ""
    text = re.sub(r"http[s]?://\S+", " ", text)
    text = re.sub(r"www\.\S+", " ", text)
    return text


def normalize_unicode(text: str) -> str:
    if not text:
        return ""
    return unicodedata.normalize("NFKC", text)


def remove_special_chars(text: str) -> str:
    if not text:
        return ""

    text = re.sub(
        r"[^\w\s\.,;:!?\-\'\"\(\)àâäéèêëîïôöùûüçæœÀÂÄÉÈÊËÎÏÔÖÙÛÜÇÆŒ]",
        " ",
        text
    )
    text = re.sub(r"[-_=]{2,}", " ", text)
    text = re.sub(r"\.{3,}", "...", text)
    return text


def normalize_spaces(text: str) -> str:
    if not text:
        return ""
    return re.sub(r"\s+", " ", text).strip()


def full_clean(text: str) -> str:
    text = clean_html(text)
    text = remove_urls(text)
    text = normalize_unicode(text)
    text = remove_special_chars(text)
    text = normalize_spaces(text)
    return text


def normalize_date(date_str: str):
    if not date_str:
        return None

    date_str = date_str.strip()

    formats = [
        "%a, %d %b %Y %H:%M:%S %z",
        "%a, %d %b %Y %H:%M:%S GMT",
        "%Y-%m-%dT%H:%M:%S%z",
        "%Y-%m-%dT%H:%M:%SZ",
        "%Y-%m-%d %H:%M:%S",
    ]

    for fmt in formats:
        try:
            dt = datetime.strptime(date_str, fmt)
            return dt.strftime("%Y-%m-%d %H:%M:%S")
        except Exception:
            continue

    return None


def detect_language(text: str) -> str:
    text = normalize_spaces(text)

    if not text or len(text) < 20:
        return "unknown"

    try:
        return detect(text[:1000])
    except Exception:
        return "unknown"


def generate_dedup_key(title: str, url: str) -> str:
    base = f"{title or ''}_{url or ''}".lower().strip()
    return hashlib.md5(base.encode("utf-8")).hexdigest()


# ══════════════════════════════════════════════════════════
#  QUALITÉ
# ══════════════════════════════════════════════════════════

def quality_check(article: dict) -> dict:
    errors = []

    if not article.get("title"):
        errors.append("MISSING_TITLE")

    if not article.get("url"):
        errors.append("MISSING_URL")

    if not article.get("published_at"):
        errors.append("MISSING_DATE")

    if article.get("language") != "fr":
        errors.append("NON_FRENCH_ARTICLE")

    if not article.get("content_clean") or article.get("word_count", 0) < 20:
        errors.append("CONTENT_TOO_SHORT")

    score = round(max(1.0 - len(errors) * 0.2, 0.0), 2)

    return {
        **article,
        "quality_score": score,
        "quality_errors": ",".join(errors) if errors else None
    }


# ══════════════════════════════════════════════════════════
#  TRAITEMENT ARTICLE
# ══════════════════════════════════════════════════════════

def process_article(raw: dict) -> dict | None:
    title_clean = full_clean(raw.get("title", ""))
    content_clean = full_clean(raw.get("content", ""))

    if not content_clean or len(content_clean.split()) < 5:
        content_clean = title_clean

    full_text = f"{title_clean} {content_clean}"
    language = detect_language(full_text)

    if language != "fr":
        return None

    published_at = normalize_date(raw.get("published_at", ""))
    word_count = len(content_clean.split())
    url = raw.get("url", "")
    article_id = raw.get("article_id")

    if not article_id:
        article_id = hashlib.md5(url.encode("utf-8")).hexdigest() if url else None

    dedup_key = generate_dedup_key(title_clean, url)

    article = {
        "article_id": article_id,
        "dedup_key": dedup_key,
        "source": raw.get("source", "unknown"),
        "title": title_clean,
        "url": url,
        "published_at": published_at,
        "content_clean": content_clean,
        "language": language,
        "word_count": word_count,
    }

    return quality_check(article)


def insert_silver(article: dict):
    query = """
        INSERT INTO articles_silver
        (article_id, dedup_key, source, title, url, published_at,
         content_clean, language, word_count, quality_score, quality_errors)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE
            dedup_key       = VALUES(dedup_key),
            source          = VALUES(source),
            title           = VALUES(title),
            url             = VALUES(url),
            published_at    = VALUES(published_at),
            content_clean   = VALUES(content_clean),
            language        = VALUES(language),
            word_count      = VALUES(word_count),
            quality_score   = VALUES(quality_score),
            quality_errors  = VALUES(quality_errors)
    """

    cursor.execute(query, (
        article["article_id"],
        article["dedup_key"],
        article["source"],
        article["title"],
        article["url"],
        article["published_at"],
        article["content_clean"],
        article["language"],
        article["word_count"],
        article["quality_score"],
        article["quality_errors"],
    ))
    db.commit()


# ══════════════════════════════════════════════════════════
#  LECTURE BRONZE → SILVER
# ══════════════════════════════════════════════════════════

def process_bronze_files():
    files = sorted([f for f in os.listdir(BRONZE_DIR) if f.endswith(".jsonl")])

    if not files:
        print("❌ Aucun fichier Bronze trouvé.")
        return

    seen_keys = set()
    total = 0
    ok = 0
    skipped = 0
    duplicates = 0
    non_fr = 0

    today = datetime.now().strftime("%Y-%m-%d")

    for filename in files:
        bronze_path = os.path.join(BRONZE_DIR, filename)
        silver_path = os.path.join(SILVER_DIR, filename.replace("articles_", "silver_"))

        print(f"📂 Traitement : {filename}")

        with open(bronze_path, "r", encoding="utf-8") as f_in, \
             open(silver_path, "w", encoding="utf-8") as f_out:

            for line in f_in:
                line = line.strip()
                if not line:
                    continue

                total += 1

                try:
                    raw = json.loads(line)
                    article = process_article(raw)

                    if article is None:
                        non_fr += 1
                        continue

                    if article["dedup_key"] in seen_keys:
                        duplicates += 1
                        continue

                    seen_keys.add(article["dedup_key"])

                    f_out.write(json.dumps(article, ensure_ascii=False) + "\n")
                    insert_silver(article)

                    try:
                        source = article.get("source", "unknown").replace("/", "-")
                        object_name = f"{source}/{today}/{article.get('article_id')}.json"
                        save_to_minio("silver", object_name, article)
                    except Exception as e:
                        print(f"  ⚠️ MinIO : {e}")

                    ok += 1

                    status = "✅" if not article["quality_errors"] else f"⚠️ {article['quality_errors']}"
                    print(f"  {status} [{article['source']}] {article['title'][:70]}")

                except Exception as e:
                    skipped += 1
                    print(f"  ❌ Erreur : {e}")

    print(f"\n{'═' * 60}")
    print(f"📥 Total lu       : {total}")
    print(f"✅ Silver OK      : {ok}")
    print(f"🌍 Non français   : {non_fr}")
    print(f"🔁 Doublons       : {duplicates}")
    print(f"❌ Ignorés erreur : {skipped}")
    print(f"📁 Local          : /{SILVER_DIR}/")
    print(f"🪣 MinIO          : bucket silver/")
    print(f"🗄️ MySQL          : articles_silver")


if __name__ == "__main__":
    print("🔄 Silver Processor démarré...\n")
    process_bronze_files()