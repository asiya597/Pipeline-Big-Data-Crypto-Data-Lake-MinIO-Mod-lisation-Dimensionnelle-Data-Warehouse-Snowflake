import snowflake.connector

conn = snowflake.connector.connect(
    account="TZ97010",
    user="ASSIA",
    password="********",
    host="tz97010.af-south-1.aws.snowflakecomputing.com"
)

print("Connected!")
conn.close()