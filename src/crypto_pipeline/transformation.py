import json
from datetime import datetime
from pathlib import Path

import pandas as pd
import boto3

from src.crypto_pipeline.config import (
    MINIO_ACCESS_KEY,
    MINIO_ENDPOINT,
    MINIO_SECRET_KEY,
    SILVER_BUCKET,
)


SILVER_COLUMNS = [
    "id",
    "symbol",
    "name",
    "market_cap_rank",
    "current_price",
    "high_24h",
    "low_24h",
    "total_volume",
    "market_cap",
    "price_change_24h",
    "price_change_percentage_24h",
]


def get_today_paths():
    now = datetime.now()

    bronze_path = (
        Path("data")
        / "bronze"
        / f"{now.year}"
        / f"{now.month:02d}"
        / f"{now.day:02d}"
        / "raw.json"
    )

    silver_path = (
        Path("data")
        / "silver"
        / f"{now.year}"
        / f"{now.month:02d}"
        / f"{now.day:02d}"
        / "crypto_markets.parquet"
    )

    return bronze_path, silver_path


def read_bronze_json(bronze_path):
    with open(bronze_path, "r", encoding="utf-8") as file:
        payload = json.load(file)

    return payload


def clean_crypto_data(payload):
    collected_at = payload["collected_at"]
    data = payload["data"]

    df = pd.DataFrame(data)

    df = df[SILVER_COLUMNS].copy()

    df = df.rename(
        columns={
            "id": "crypto_id",
        }
    )

    df["symbol"] = df["symbol"].str.upper()
    df["collected_at"] = collected_at

    numeric_columns = [
        "market_cap_rank",
        "current_price",
        "high_24h",
        "low_24h",
        "total_volume",
        "market_cap",
        "price_change_24h",
        "price_change_percentage_24h",
    ]
    print(df.isnull().sum())

    for column in numeric_columns:
     df[column] = pd.to_numeric(df[column], errors="coerce")

# Handle missing values
    df["high_24h"] = df["high_24h"].fillna(df["current_price"])
    df["low_24h"] = df["low_24h"].fillna(df["current_price"])

    df["price_change_24h"] = df["price_change_24h"].fillna(0)
    df["price_change_percentage_24h"] = (
    df["price_change_percentage_24h"].fillna(0)
)

    df = df.dropna(
    subset=[
        "crypto_id",
        "symbol",
        "name",
        "current_price"
    ]
)

    print(df.isnull().sum())

    return df


def save_to_silver(df, silver_path):
    silver_path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(silver_path, index=False)

    print(f"Silver data saved to {silver_path}")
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


def upload_silver_to_minio(silver_path):
    client = get_minio_client()
    create_bucket_if_not_exists(client, SILVER_BUCKET)

    parts = silver_path.parts
    object_key = "/".join(parts[2:])

    client.upload_file(
        str(silver_path),
        SILVER_BUCKET,
        object_key,
    )

    print(f"Silver data uploaded to {SILVER_BUCKET}/{object_key}")    

def run_transformation():
    bronze_path, silver_path = get_today_paths()
    payload = read_bronze_json(bronze_path)
    df = clean_crypto_data(payload)
    save_to_silver(df, silver_path)
    upload_silver_to_minio(silver_path)


if __name__ == "__main__":
    run_transformation()

    