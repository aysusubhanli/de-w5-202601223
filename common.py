import os, sys
os.environ["PYSPARK_PYTHON"] = sys.executable
from pyspark.sql import SparkSession, functions as F

SID = "202601223"

def get_spark():
    return (SparkSession.builder.master("local[*]").appName(f"w5_{SID}")
            .config("spark.driver.memory", "6g").getOrCreate())

def read_raw(spark):
    return spark.read.parquet(f"trips_{SID}")

def clean(df):
    return (df.dropna()
              .filter((F.col("fare") > 0) & (F.col("distance_km") > 0))
              .withColumn("payment", F.lower(F.trim("payment"))))
