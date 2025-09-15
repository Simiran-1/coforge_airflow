from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date
import sys

def main(input_path, mysql_url, mysql_user, mysql_password):
    spark = SparkSession.builder \
        .appName("YellowTaxiETL") \
        .getOrCreate()

    # Detect file type
    if input_path.endswith(".parquet"):
        df = spark.read.parquet(input_path)
    else:
        df = spark.read.option("header", True).csv(input_path)

    # Basic cleaning
    if "tpep_pickup_datetime" in df.columns and "tpep_dropoff_datetime" in df.columns:
        df = df.withColumn("tpep_pickup_datetime", to_date(col("tpep_pickup_datetime"))) \
               .withColumn("tpep_dropoff_datetime", to_date(col("tpep_dropoff_datetime")))

    if "fare_amount" in df.columns:
        df = df.filter(col("fare_amount") > 0)

    # Write to MySQL
    df.write.format("jdbc") \
        .option("url", mysql_url) \
        .option("dbtable", "yellow_taxi_trips") \
        .option("user", mysql_user) \
        .option("password", mysql_password) \
        .option("driver", "com.mysql.cj.jdbc.Driver") \
        .mode("overwrite") \
        .save()

    spark.stop()

if __name__ == "__main__":
    input_path = sys.argv[1]
    mysql_url = sys.argv[2]
    mysql_user = sys.argv[3]
    mysql_password = sys.argv[4]
    main(input_path, mysql_url, mysql_user, mysql_password)
