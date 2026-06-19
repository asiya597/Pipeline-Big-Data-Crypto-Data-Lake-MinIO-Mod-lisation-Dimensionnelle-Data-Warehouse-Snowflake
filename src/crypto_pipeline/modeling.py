from datetime import datetime
from pathlib import Path

import boto3
import pandas as pd

from src.crypto_pipeline.config import (
    GOLD_BUCKET,
    MINIO_ACCESS_KEY,
    MINIO_ENDPOINT,
    MINIO_SECRET_KEY,
)


def get_today_paths():
    now = datetime.now()

    silver_path = (
        Path("data")
        / "silver"
        / f"{now.year}"
        / f"{now.month:02d}"
        / f"{now.day:02d}"
        / "crypto_markets.parquet"
    )

    gold_path = (
        Path("data")
        / "gold"
        / f"{now.year}"
        / f"{now.month:02d}"
        / f"{now.day:02d}"
    )

    return silver_path, gold_path


def read_silver_data(silver_path):
    return pd.read_parquet(silver_path)


def build_dim_crypto(df):
    dim_crypto = (
        df[
            [
                "crypto_id",
                "name",
                "symbol",
                "market_cap_rank",
            ]
        ]
        .drop_duplicates()
        .reset_index(drop=True)
    )

    dim_crypto.insert(
        0,
        "crypto_key",
        range(1, len(dim_crypto) + 1),
    )

    return dim_crypto


def build_dim_date(df):
    dates = pd.DataFrame()

    dates["full_date"] = df["collected_at"].dt.date

    dim_date = (
        dates.drop_duplicates()
        .reset_index(drop=True)
    )

    dim_date["date_key"] = (
        pd.to_datetime(dim_date["full_date"])
        .dt.strftime("%Y%m%d")
        .astype(int)
    )

    dim_date["year"] = (
        pd.to_datetime(dim_date["full_date"])
        .dt.year
    )

    dim_date["month"] = (
        pd.to_datetime(dim_date["full_date"])
        .dt.month
    )

    dim_date["week"] = (
        pd.to_datetime(dim_date["full_date"])
        .dt.isocalendar()
        .week
        .astype(int)
    )

    dim_date["day"] = (
        pd.to_datetime(dim_date["full_date"])
        .dt.day
    )

    dim_date = dim_date[
        [
            "date_key",
            "full_date",
            "year",
            "month",
            "week",
            "day",
        ]
    ]

    return dim_date


def build_fact_table(df, dim_crypto, dim_date):
    fact = df.copy()

    fact = fact.merge(
        dim_crypto[
            [
                "crypto_key",
                "crypto_id",
            ]
        ],
        on="crypto_id",
        how="left",
    )

    fact["full_date"] = fact["collected_at"].dt.date

    fact = fact.merge(
        dim_date[
            [
                "date_key",
                "full_date",
            ]
        ],
        on="full_date",
        how="left",
    )

    if fact["crypto_key"].isnull().any():
        raise ValueError(
            "Foreign key crypto_key contains NULL values"
        )

    if fact["date_key"].isnull().any():
        raise ValueError(
            "Foreign key date_key contains NULL values"
        )

    fact_crypto_market = fact[
        [
            "crypto_key",
            "date_key",
            "collected_at",
            "current_price",
            "high_24h",
            "low_24h",
            "total_volume",
            "market_cap",
            "price_change_24h",
            "price_change_percentage_24h",
        ]
    ].copy()

    fact_crypto_market.insert(
        0,
        "market_fact_key",
        range(
            1,
            len(fact_crypto_market) + 1,
        ),
    )

    return fact_crypto_market


def save_gold_tables(
    dim_crypto,
    dim_date,
    fact_crypto_market,
    gold_path,
):
    gold_path.mkdir(
        parents=True,
        exist_ok=True,
    )

    dim_crypto.to_parquet(
        gold_path / "dim_crypto.parquet",
        index=False,
    )

    dim_date.to_parquet(
        gold_path / "dim_date.parquet",
        index=False,
    )

    fact_crypto_market.to_parquet(
        gold_path / "fact_crypto_market.parquet",
        index=False,
    )

    print("Gold tables saved locally")


def get_minio_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )


def create_bucket_if_not_exists(
    client,
    bucket_name,
):
    buckets = client.list_buckets()

    bucket_names = [
        bucket["Name"]
        for bucket in buckets["Buckets"]
    ]

    if bucket_name not in bucket_names:
        client.create_bucket(
            Bucket=bucket_name
        )


def upload_gold_to_minio(gold_path):
    client = get_minio_client()

    create_bucket_if_not_exists(
        client,
        GOLD_BUCKET,
    )

    parquet_files = [
        "dim_crypto.parquet",
        "dim_date.parquet",
        "fact_crypto_market.parquet",
    ]

    for file_name in parquet_files:
        file_path = gold_path / file_name

        object_key = "/".join(
            file_path.parts[2:]
        )

        client.upload_file(
            str(file_path),
            GOLD_BUCKET,
            object_key,
        )

        print(
            f"Uploaded {file_name} to "
            f"{GOLD_BUCKET}/{object_key}"
        )


def run_modeling():
    silver_path, gold_path = get_today_paths()

    df = read_silver_data(
        silver_path
    )

    df["collected_at"] = pd.to_datetime(
        df["collected_at"]
    )

    dim_crypto = build_dim_crypto(df)

    dim_date = build_dim_date(df)

    fact_crypto_market = build_fact_table(
        df,
        dim_crypto,
        dim_date,
    )

    save_gold_tables(
        dim_crypto,
        dim_date,
        fact_crypto_market,
        gold_path,
    )

    upload_gold_to_minio(
        gold_path
    )


if __name__ == "__main__":
    run_modeling()