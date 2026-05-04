# minio_client.py
import io
import json
from minio import Minio
from minio.error import S3Error

MINIO_ENDPOINT  = "localhost:9000"
MINIO_USER      = "minioadmin"
MINIO_PASSWORD  = "minioadmin"
BUCKETS         = ["bronze", "silver", "gold"]

client = Minio(
    MINIO_ENDPOINT,
    access_key=MINIO_USER,
    secret_key=MINIO_PASSWORD,
    secure=False
)

def init_buckets():
    """Crée les buckets s'ils n'existent pas"""
    for bucket in BUCKETS:
        if not client.bucket_exists(bucket):
            client.make_bucket(bucket)
            print(f"  ✅ Bucket créé : {bucket}")
        else:
            print(f"  ℹ️  Bucket existe : {bucket}")

def save_to_minio(bucket: str, object_name: str, article: dict):
    """Sauvegarde un article JSON dans MinIO"""
    data      = json.dumps(article, ensure_ascii=False).encode("utf-8")
    data_stream = io.BytesIO(data)
    client.put_object(
        bucket,
        object_name,
        data=data_stream,
        length=len(data),
        content_type="application/json"
    )