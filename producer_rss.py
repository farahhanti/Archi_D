import json
import time
import hashlib
import feedparser
from kafka import KafkaProducer
from langdetect import detect, DetectorFactory

DetectorFactory.seed = 0

KAFKA_TOPIC = "news.rss"
KAFKA_SERVER = "localhost:9092"

RSS_FEEDS = [
    # === MÉDIAS FRANÇAIS GÉNÉRALISTES ===
    {"name": "Le Monde", "url": "https://www.lemonde.fr/rss/une.xml"},
    {"name": "France 24 FR", "url": "https://www.france24.com/fr/rss"},
    {"name": "RFI FR", "url": "https://www.rfi.fr/fr/rss"},
    {"name": "Le Figaro", "url": "https://www.lefigaro.fr/rss/figaro_actualites.xml"},
    {"name": "Libération", "url": "https://www.liberation.fr/arc/outboundfeeds/rss/"},
    {"name": "L'Express", "url": "https://www.lexpress.fr/rss/alaune.xml"},
    {"name": "20 Minutes", "url": "https://www.20minutes.fr/feeds/rss/actu"},
    {"name": "L'Obs", "url": "https://www.nouvelobs.com/rss.xml"},
    {"name": "BFM TV", "url": "https://www.bfmtv.com/rss/info/flux-rss/flux-toutes-les-actualites/"},
    {"name": "Le Point", "url": "https://www.lepoint.fr/rss.xml"},
    {"name": "Marianne", "url": "https://www.marianne.net/rss.xml"},
    {"name": "La Croix", "url": "https://www.la-croix.com/RSS/UNIVERS"},
    {"name": "L'Humanité", "url": "https://www.humanite.fr/rss.xml"},
    {"name": "RTL", "url": "https://www.rtl.fr/rss"},
    {"name": "Europe 1", "url": "https://www.europe1.fr/rss.xml"},
    {"name": "Le Parisien", "url": "https://www.leparisien.fr/rss.xml"},

    # === TECH / DATA / DIGITAL ===
    {"name": "Blog du Modérateur", "url": "https://www.blogdumoderateur.com/feed/"},
    {"name": "Siècle Digital", "url": "https://siecledigital.fr/feed/"},
    {"name": "Frenchweb", "url": "https://www.frenchweb.fr/feed"},
    {"name": "L'Usine Digitale", "url": "https://www.usine-digitale.fr/rss/"},
    {"name": "ZDNet FR", "url": "https://www.zdnet.fr/feeds/rss/actualites/"},
    {"name": "01net", "url": "https://www.01net.com/rss/"},
    {"name": "Numerama", "url": "https://www.numerama.com/feed/"},
    {"name": "Presse Citron", "url": "https://www.presse-citron.net/feed/"},
    {"name": "Silicon FR", "url": "https://www.silicon.fr/feed"},
    {"name": "Journal du Net", "url": "https://www.journaldunet.com/rss/"},

    # === ÉCONOMIE / BUSINESS ===
    {"name": "Les Echos", "url": "https://www.lesechos.fr/rss/rss_une.xml"},
    {"name": "BFM Business", "url": "https://www.bfmtv.com/rss/economie/"},
    {"name": "Capital", "url": "https://www.capital.fr/rss"},
    {"name": "Challenges", "url": "https://www.challenges.fr/rss.xml"},
    {"name": "La Tribune", "url": "https://www.latribune.fr/rss/rubrique/une.rss"},
    {"name": "Forbes FR", "url": "https://www.forbes.fr/feed/"},

    # === MARKETING / CM ===
    {"name": "Stratégies", "url": "https://www.strategies.fr/rss.xml"},
    {"name": "Webmarketing & Com", "url": "https://www.webmarketing-com.com/feed"},
    {"name": "Arobasenet", "url": "https://www.arobasenet.com/feed"},

    # === DATA / IA ===
    {"name": "Le Big Data", "url": "https://www.lebigdata.fr/feed"},
    {"name": "Actuia", "url": "https://actuia.com/feed/"},
    {"name": "DataScientest Blog", "url": "https://datascientest.com/feed"},
    {"name": "L'ADN", "url": "https://www.ladn.eu/feed/"},
]

# ── IDs déjà envoyés (anti-doublon session) ───────────────
seen_ids = set()

# ── Producer Kafka ─────────────────────────────────────────
producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8")
)

# ══════════════════════════════════════════════════════════
#  FONCTIONS
# ══════════════════════════════════════════════════════════

def build_article(entry, source_name):
    title     = entry.get("title", "").strip()
    link      = entry.get("link", "").strip()
    published = entry.get("published", "").strip()
    summary   = entry.get("summary", "").strip()

    article_id = hashlib.md5(link.encode("utf-8")).hexdigest()

    return {
        "article_id":   article_id,
        "source":       source_name,
        "title":        title,
        "url":          link,
        "published_at": published,
        "content":      summary,
        "language":     "fr"
    }

def is_french_article(article):
    text = f"{article.get('title', '')} {article.get('content', '')}".strip()
    if not text:
        return False
    try:
        return detect(text) == "fr"
    except Exception:
        return False

# ══════════════════════════════════════════════════════════
#  BOUCLE PRINCIPALE
# ══════════════════════════════════════════════════════════

print("🚀 Producer RSS français démarré...\n")

while True:
    try:
        new_count = 0

        for feed_info in RSS_FEEDS:
            source_name = feed_info["name"]
            feed_url    = feed_info["url"]

            try:
                feed = feedparser.parse(feed_url)

                if getattr(feed, "bozo", 0) and not feed.entries:
                    print(f"  ⚠️  Flux inaccessible : {source_name}")
                    continue

                for entry in feed.entries:
                    article = build_article(entry, source_name)

                    # Filtres
                    if not article["url"]:
                        continue
                    if article["article_id"] in seen_ids:
                        continue
                    if not is_french_article(article):
                        continue

                    # Envoi Kafka
                    producer.send(KAFKA_TOPIC, article)
                    producer.flush()

                    seen_ids.add(article["article_id"])
                    new_count += 1
                    print(f"  ✅ [{source_name}] {article['title'][:70]}")

            except Exception as e:
                print(f"  ❌ Erreur source {source_name} : {e}")
                continue

        print(f"\n📊 {new_count} nouveaux articles envoyés")
        print(f"📦 Total session : {len(seen_ids)} articles")
        print(f"⏳ Pause 30 secondes...\n")
        time.sleep(30)

    except KeyboardInterrupt:
        print("\n🛑 Producer arrêté manuellement.")
        break
    except Exception as e:
        print(f"❌ Erreur générale : {e}")
        time.sleep(10)