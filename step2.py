import os, sys
os.environ["PYSPARK_PYTHON"] = sys.executable
from pyspark.sql import SparkSession

spark = (SparkSession.builder
         .master("local[*]")
         .appName("w5_202601223")
         .config("spark.driver.memory", "6g")
         .getOrCreate())

df = spark.read.parquet("trips_202601223")
print("Setir sayi:", df.count())
print("Partition sayi:", df.rdd.getNumPartitions())
df.printSchema()

input("Spark UI: http://localhost:4040  -  bitirmek ucun Enter basin")
spark.stop()