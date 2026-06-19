import os
from dotenv import load_dotenv

load_dotenv()

COINGECKO_API_URL = os.getenv(
    "COINGECKO_API_URL",
    "https://api.coingecko.com/api/v3/coins/markets"
)

VS_CURRENCY = os.getenv("VS_CURRENCY", "usd")
PER_PAGE = int(os.getenv("PER_PAGE", "100"))
PAGE = int(os.getenv("PAGE", "1"))

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
print("MINIO =", MINIO_ENDPOINT)

BRONZE_BUCKET = os.getenv("BRONZE_BUCKET", "crypto-bronze")
SILVER_BUCKET = os.getenv("SILVER_BUCKET", "crypto-silver")
GOLD_BUCKET = os.getenv("GOLD_BUCKET", "crypto-gold")

SNOWFLAKE_ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT")
SNOWFLAKE_USER = os.getenv("SNOWFLAKE_USER")
SNOWFLAKE_PASSWORD = os.getenv("SNOWFLAKE_PASSWORD")
SNOWFLAKE_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE")
SNOWFLAKE_DATABASE = os.getenv("SNOWFLAKE_DATABASE", "CRYPTO_DWH")
SNOWFLAKE_SCHEMA = os.getenv("SNOWFLAKE_SCHEMA", "CRYPTO_ANALYTICS")