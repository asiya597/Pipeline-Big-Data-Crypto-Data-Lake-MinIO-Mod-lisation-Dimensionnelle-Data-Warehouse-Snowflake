import json
from datetime import datetime
from pathlib import Path
import boto3
import requests

from src.crypto_pipeline.config import (
    BRONZE_BUCKET,
    COINGECKO_API_URL,
    MINIO_ACCESS_KEY,
    MINIO_ENDPOINT,
    MINIO_SECRET_KEY,
    PAGE,
    PER_PAGE,
    VS_CURRENCY,
)


def get_minio_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )


def create_bucket_if_not_exists(client, bucket_name):
    buckets = client.list_buckets()
    bucket_names = [bucket["Name"] for bucket in buckets["Buckets"]]

    if bucket_name not in bucket_names:
        client.create_bucket(Bucket=bucket_name)


def fetch_crypto_data():
    params = {
        "vs_currency": VS_CURRENCY,
        "order": "market_cap_desc",
        "per_page": PER_PAGE,
        "page": PAGE,
        "sparkline": "false",
    }

    response = requests.get(COINGECKO_API_URL, params=params, timeout=30)
    response.raise_for_status()

    return response.json()


def save_raw_to_bronze(data):
    client = get_minio_client()
    create_bucket_if_not_exists(client, BRONZE_BUCKET)

    now = datetime.now()
    object_key = f"{now.year}/{now.month:02d}/{now.day:02d}/raw.json"

    payload = {
        "collected_at": now.isoformat(),
        "source": "CoinGecko API",
        "data": data,
    }
    local_path = Path("data") / "bronze" / f"{now.year}" / f"{now.month:02d}" / f"{now.day:02d}" / "raw.json"
    local_path.parent.mkdir(parents=True, exist_ok=True)

    with open(local_path, "w", encoding="utf-8") as file:
        json.dump(payload, file, indent=4)

    print(f"Local raw data saved to {local_path}")
    client.put_object(
        Bucket=BRONZE_BUCKET,
        Key=object_key,
        Body=json.dumps(payload),
        ContentType="application/json",
    )

    print(f"Raw data saved to {BRONZE_BUCKET}/{object_key}")


def run_ingestion():
    data = fetch_crypto_data()
    save_raw_to_bronze(data)


if __name__ == "__main__":
    run_ingestion()