import json
import os
from datetime import datetime
from kafka import KafkaConsumer
import mysql.connector
from minio_client import init_buckets, save_to_minio

KAFKA_TOPIC = "news.rss"
KAFKA_SERVER = "localhost:9092"
BRONZE_DIR = "bronze"

os.makedirs(BRONZE_DIR, exist_ok=True)

# ── Init MinIO ─────────────────────────────────────────────
print("🪣 Initialisation des buckets MinIO...")
init_buckets()

# ── MySQL ──────────────────────────────────────────────────
db = mysql.connector.connect(
    host="localhost",
    user="root",
    password="root",
    database="news_db"
)
cursor = db.cursor()

# ── Kafka Consumer ─────────────────────────────────────────
consumer = KafkaConsumer(
    KAFKA_TOPIC,
    bootstrap_servers=KAFKA_SERVER,
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id="news-consumer-group-bronze",
    value_deserializer=lambda x: json.loads(x.decode("utf-8"))
)

print("✅ Consumer démarré...\n")

for message in consumer:
    article = message.value

    print(f"📰 [{article.get('source')}] {article.get('title', '')[:60]}")

    today = datetime.now().strftime("%Y-%m-%d")

    # ── 1. Sauvegarde locale JSONL (Bronze) ────────────────
    bronze_file = os.path.join(BRONZE_DIR, f"articles_{today}.jsonl")
    with open(bronze_file, "a", encoding="utf-8") as f:
        f.write(json.dumps(article, ensure_ascii=False) + "\n")

    # ── 2. Sauvegarde MinIO (Data Lake Bronze) ─────────────
    try:
        object_name = f"{article.get('source', 'unknown')}/{today}/{article.get('article_id')}.json"
        save_to_minio("bronze", object_name, article)
    except Exception as e:
        print(f"  ⚠️  MinIO erreur : {e}")

    # ── 3. Insert MySQL ────────────────────────────────────
    insert_query = """
        INSERT IGNORE INTO articles
        (article_id, source, title, url, published_at, content)
        VALUES (%s, %s, %s, %s, %s, %s)
    """
    values = (
        article.get("article_id"),
        article.get("source"),
        article.get("title"),
        article.get("url"),
        article.get("published_at"),
        article.get("content")
    )
    cursor.execute(insert_query, values)
    db.commit()