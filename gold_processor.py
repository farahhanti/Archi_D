import json
import os
import re
import mysql.connector
from datetime import datetime
from collections import Counter
from minio_client import save_to_minio

SILVER_DIR = "silver"
GOLD_DIR   = "gold"
os.makedirs(GOLD_DIR, exist_ok=True)

# ── MySQL ──────────────────────────────────────────────────
db = mysql.connector.connect(
    host="localhost",
    user="root",
    password="root",
    database="news_db"
)
cursor = db.cursor()

# ── Création tables Gold ───────────────────────────────────
tables = [
    """
    CREATE TABLE IF NOT EXISTS gold_articles_par_jour (
        id          INT AUTO_INCREMENT PRIMARY KEY,
        date_jour   DATE UNIQUE,
        nb_articles INT,
        updated_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS gold_articles_par_source (
        id          INT AUTO_INCREMENT PRIMARY KEY,
        source      VARCHAR(255) UNIQUE,
        nb_articles INT,
        updated_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS gold_top_keywords (
        id         INT AUTO_INCREMENT PRIMARY KEY,
        keyword    VARCHAR(255),
        frequency  INT,
        date_jour  DATE,
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
        UNIQUE KEY unique_kw_date (keyword, date_jour)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS gold_articles_par_langue (
        id          INT AUTO_INCREMENT PRIMARY KEY,
        language    VARCHAR(10) UNIQUE,
        nb_articles INT,
        updated_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
    )
    """
]

for table_sql in tables:
    cursor.execute(table_sql)
db.commit()
print("✅ Tables Gold prêtes\n")

# ══════════════════════════════════════════════════════════
#  STOPWORDS FR
# ══════════════════════════════════════════════════════════

STOPWORDS = {
    "le", "la", "les", "un", "une", "des", "de", "du", "en", "et",
    "est", "il", "elle", "ils", "elles", "nous", "vous", "on", "que",
    "qui", "quoi", "dans", "sur", "avec", "pour", "par", "au", "aux",
    "ce", "se", "sa", "son", "ses", "ne", "pas", "plus", "très", "tout",
    "mais", "ou", "donc", "or", "ni", "car", "si", "à", "y", "je", "tu",
    "lors", "après", "avant", "entre", "vers", "sous", "dont", "cette",
    "cet", "ces", "mon", "ton", "leur", "leurs", "a", "an", "the", "of",
    "in", "to", "and", "is", "it", "for", "are", "also", "has", "been"
}

def extract_keywords(text: str, top_n: int = 50) -> list:
    if not text:
        return []
    words = re.findall(r'\b[a-zA-ZÀ-ÿ]{4,}\b', text.lower())
    words = [w for w in words if w not in STOPWORDS]
    return Counter(words).most_common(top_n)

# ══════════════════════════════════════════════════════════
#  LECTURE SILVER
# ══════════════════════════════════════════════════════════

def load_silver_articles() -> list:
    files = sorted([f for f in os.listdir(SILVER_DIR) if f.endswith(".jsonl")])
    articles = []

    for filename in files:
        path = os.path.join(SILVER_DIR, filename)
        with open(path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line:
                    try:
                        articles.append(json.loads(line))
                    except:
                        continue

    print(f"📥 {len(articles)} articles Silver chargés\n")
    return articles

# ══════════════════════════════════════════════════════════
#  CALCULS GOLD
# ══════════════════════════════════════════════════════════

def compute_par_jour(articles: list) -> dict:
    counter = Counter()
    for a in articles:
        date = a.get("published_at", "")
        if date:
            try:
                day = str(date)[:10]
                counter[day] += 1
            except:
                continue
    return dict(counter)

def compute_par_source(articles: list) -> dict:
    counter = Counter()
    for a in articles:
        counter[a.get("source", "unknown")] += 1
    return dict(counter)

def compute_par_langue(articles: list) -> dict:
    counter = Counter()
    for a in articles:
        counter[a.get("language", "unknown")] += 1
    return dict(counter)

def compute_keywords(articles: list) -> list:
    all_text = " ".join([
        f"{a.get('title', '')} {a.get('content_clean', '')}"
        for a in articles
    ])
    return extract_keywords(all_text, top_n=50)

# ══════════════════════════════════════════════════════════
#  INSERTION MYSQL
# ══════════════════════════════════════════════════════════

def insert_par_jour(data: dict):
    for date_jour, nb in data.items():
        cursor.execute("""
            INSERT INTO gold_articles_par_jour (date_jour, nb_articles)
            VALUES (%s, %s)
            ON DUPLICATE KEY UPDATE nb_articles = %s
        """, (date_jour, nb, nb))
    db.commit()
    print(f"  ✅ gold_articles_par_jour    : {len(data)} jours")

def insert_par_source(data: dict):
    for source, nb in data.items():
        cursor.execute("""
            INSERT INTO gold_articles_par_source (source, nb_articles)
            VALUES (%s, %s)
            ON DUPLICATE KEY UPDATE nb_articles = %s
        """, (source, nb, nb))
    db.commit()
    print(f"  ✅ gold_articles_par_source  : {len(data)} sources")

def insert_par_langue(data: dict):
    for lang, nb in data.items():
        cursor.execute("""
            INSERT INTO gold_articles_par_langue (language, nb_articles)
            VALUES (%s, %s)
            ON DUPLICATE KEY UPDATE nb_articles = %s
        """, (lang, nb, nb))
    db.commit()
    print(f"  ✅ gold_articles_par_langue  : {len(data)} langues")

def insert_keywords(keywords: list):
    today = datetime.now().strftime("%Y-%m-%d")
    for keyword, freq in keywords:
        cursor.execute("""
            INSERT INTO gold_top_keywords (keyword, frequency, date_jour)
            VALUES (%s, %s, %s)
            ON DUPLICATE KEY UPDATE frequency = %s
        """, (keyword, freq, today, freq))
    db.commit()
    print(f"  ✅ gold_top_keywords         : {len(keywords)} mots-clés")

# ══════════════════════════════════════════════════════════
#  SAUVEGARDE MINIO + LOCAL
# ══════════════════════════════════════════════════════════

def save_gold(par_jour, par_source, par_langue, keywords):
    today = datetime.now().strftime("%Y-%m-%d")

    data = {
        f"par_jour/{today}.json":   {"data": par_jour},
        f"par_source/{today}.json": {"data": par_source},
        f"par_langue/{today}.json": {"data": par_langue},
        f"keywords/{today}.json":   {"data": dict(keywords)},
    }

    for object_name, content in data.items():
        # Local
        local_path = os.path.join(GOLD_DIR, object_name.replace("/", "_"))
        with open(local_path, "w", encoding="utf-8") as f:
            json.dump(content, f, ensure_ascii=False, indent=2)

        # MinIO
        try:
            save_to_minio("gold", object_name, content)
        except Exception as e:
            print(f"  ⚠️  MinIO Gold erreur : {e}")

    print(f"  ✅ Local + MinIO Gold : 4 fichiers sauvegardés")

# ══════════════════════════════════════════════════════════
#  RÉSUMÉ TERMINAL
# ══════════════════════════════════════════════════════════

def print_summary(par_jour, par_source, par_langue, keywords):
    print("\n" + "═"*60)
    print("📊 RÉSUMÉ GOLD LAYER")
    print("═"*60)

    print("\n📅 Articles par jour (Top 5) :")
    for date, nb in sorted(par_jour.items(), key=lambda x: x[1], reverse=True)[:5]:
        print(f"   {date} → {nb} articles")

    print("\n📰 Articles par source (Top 10) :")
    for source, nb in sorted(par_source.items(), key=lambda x: x[1], reverse=True)[:10]:
        print(f"   {source:<30} → {nb} articles")

    print("\n🌍 Articles par langue :")
    for lang, nb in sorted(par_langue.items(), key=lambda x: x[1], reverse=True):
        print(f"   {lang} → {nb} articles")

    print("\n🔑 Top 20 mots-clés :")
    for keyword, freq in keywords[:20]:
        print(f"   {keyword:<20} → {freq} occurrences")

    print("\n" + "═"*60)

# ══════════════════════════════════════════════════════════
#  LANCEMENT
# ══════════════════════════════════════════════════════════

if __name__ == "__main__":
    print("🔄 Gold Processor démarré...\n")

    articles = load_silver_articles()

    if not articles:
        print("❌ Aucun article Silver trouvé. Lance d'abord silver_processor.py")
        exit()

    print("⚙️  Calcul des agrégats...\n")
    par_jour   = compute_par_jour(articles)
    par_source = compute_par_source(articles)
    par_langue = compute_par_langue(articles)
    keywords   = compute_keywords(articles)

    print("💾 Insertion MySQL...\n")
    insert_par_jour(par_jour)
    insert_par_source(par_source)
    insert_par_langue(par_langue)
    insert_keywords(keywords)

    print("\n💾 Sauvegarde Gold...")
    save_gold(par_jour, par_source, par_langue, keywords)

    print_summary(par_jour, par_source, par_langue, keywords)