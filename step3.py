from common import *

spark = get_spark()
df = read_raw(spark)
mark = F.concat(F.lit("["), F.col("payment"), F.lit("]")).alias("payment")

total = df.count()
print("Xam setir:", total)
print("Null olan setir:", total - df.dropna().count())
print("fare <= 0:", df.filter(F.col("fare") <= 0).count())
print("distance_km <= 0:", df.filter(F.col("distance_km") <= 0).count())
print("Odenis usulu - evvel:")
df.groupBy(mark).count().orderBy("payment").show()

c = clean(df)
n = c.count()
print("Temiz setir:", n, " Silinen:", total - n)
print("Odenis usulu - sonra:")
c.groupBy(mark).count().orderBy("payment").show()
spark.stop()
