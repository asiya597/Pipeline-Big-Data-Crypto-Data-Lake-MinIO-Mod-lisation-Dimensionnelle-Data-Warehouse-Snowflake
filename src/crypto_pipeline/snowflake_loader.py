
from pathlib import Path

import pandas as pd
import snowflake.connector

from src.crypto_pipeline.config import (
    SNOWFLAKE_ACCOUNT,
    SNOWFLAKE_USER,
    SNOWFLAKE_PASSWORD,
    SNOWFLAKE_WAREHOUSE,
    SNOWFLAKE_DATABASE,
    SNOWFLAKE_SCHEMA,
)


def get_connection():
    return snowflake.connector.connect(
        account=SNOWFLAKE_ACCOUNT,
        user=SNOWFLAKE_USER,
        password=SNOWFLAKE_PASSWORD,
        warehouse=SNOWFLAKE_WAREHOUSE,
        database=SNOWFLAKE_DATABASE,
        schema=SNOWFLAKE_SCHEMA,
    )


def get_all_gold_files():
    gold_root = Path("data") / "gold"

    all_files = []

    for year_dir in gold_root.iterdir():
        if not year_dir.is_dir():
            continue

        for month_dir in year_dir.iterdir():
            if not month_dir.is_dir():
                continue

            for day_dir in month_dir.iterdir():
                if not day_dir.is_dir():
                    continue

                all_files.append(
                    {
                        "DIM_CRYPTO": day_dir / "dim_crypto.parquet",
                        "DIM_DATE": day_dir / "dim_date.parquet",
                        "FACT_CRYPTO_MARKET": day_dir / "fact_crypto_market.parquet",
                    }
                )

    return sorted(
        all_files,
        key=lambda x: str(x["FACT_CRYPTO_MARKET"])
    )


def load_table(cursor, table_name, parquet_path):
    if not parquet_path.exists():
        print(f"File not found: {parquet_path}")
        return

    df = pd.read_parquet(parquet_path)

    print(f"\n===== {table_name} =====")
    print(f"Rows: {len(df)}")

    # Convert datetime columns to string
    for col in df.columns:
        if pd.api.types.is_datetime64_any_dtype(df[col]):
            df[col] = df[col].astype(str)

    # Replace NaN with None
    df = df.astype(object)
    df = df.where(pd.notnull(df), None)

    # Clean dimensions before reload
    if table_name == "DIM_CRYPTO":
        cursor.execute("TRUNCATE TABLE DIM_CRYPTO")

    elif table_name == "DIM_DATE":
        cursor.execute("TRUNCATE TABLE DIM_DATE")

    columns = ",".join(df.columns)
    placeholders = ",".join(["%s"] * len(df.columns))

    insert_sql = f"""
        INSERT INTO {table_name}
        ({columns})
        VALUES ({placeholders})
    """

    data = df.values.tolist()

    print(df.dtypes)
    print(data[0])

    cursor.executemany(insert_sql, data)

    print(f"{len(df)} rows inserted into {table_name}")


def run_load():

    conn = get_connection()
    cursor = conn.cursor()

    try:

        
        cursor.execute("TRUNCATE TABLE FACT_CRYPTO_MARKET")
        cursor.execute("TRUNCATE TABLE DIM_DATE")
        cursor.execute("TRUNCATE TABLE DIM_CRYPTO")

        all_gold_files = get_all_gold_files()

        for daily_files in all_gold_files:

            load_table(
                cursor,
                "DIM_CRYPTO",
                daily_files["DIM_CRYPTO"]
            )

            load_table(
                cursor,
                "DIM_DATE",
                daily_files["DIM_DATE"]
            )

            load_table(
                cursor,
                "FACT_CRYPTO_MARKET",
                daily_files["FACT_CRYPTO_MARKET"]
            )

        conn.commit()

        print("Snowflake loading completed successfully")

    except Exception as e:
        conn.rollback()
        print(f"Error: {e}")
        raise

    finally:
        cursor.close()
        conn.close()


if __name__ == "__main__":
    run_load()
