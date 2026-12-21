import time, statistics
from common import *

spark = get_spark()
df = clean(read_raw(spark))
zones = spark.read.csv(f"zones_{SID}.csv", header=True, inferSchema=True)
cond = df.pickup_zone == zones.zone_id

def agg(joined):
    return (joined.groupBy("district", F.to_date("pickup_ts").alias("day"))
            .agg(F.count("*").alias("trips"),
                 F.round(F.sum("fare"), 2).alias("revenue"),
                 F.round(F.avg("distance_km"), 3).alias("avg_km")))

res = agg(df.join(F.broadcast(zones), cond))
res.orderBy("district", "day").show(10)
print("Netice setir sayi:", res.count())

df.createOrReplaceTempView("trips")
zones.createOrReplaceTempView("zones")
sql = spark.sql("""
SELECT /*+ BROADCAST(z) */ z.district, to_date(t.pickup_ts) AS day,
       count(*) AS trips, round(sum(t.fare), 2) AS revenue,
       round(avg(t.distance_km), 3) AS avg_km
FROM trips t JOIN zones z ON t.pickup_zone = z.zone_id
GROUP BY z.district, to_date(t.pickup_ts)
""")
a, b = res.alias("a"), sql.alias("b")
same = a.join(b, ["district", "day"]).filter(
    (F.col("a.trips") == F.col("b.trips")) &
    (F.abs(F.col("a.revenue") - F.col("b.revenue")) < 0.05)).count()
print("SQL ile uygun setir:", same)

def measure(name, frame):
    spark.sparkContext.setJobDescription(name)
    t = []
    for i in range(3):
        s = time.time()
        frame.write.format("noop").mode("overwrite").save()
        t.append(time.time() - s)
    print(name, "olcmeler:", [round(x, 2) for x in t], "median:", round(statistics.median(t), 2))

print("=== BROADCAST PLAN ===")
res.explain("formatted")
measure("step4 broadcast", res)

spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
res2 = agg(df.join(zones, cond))
print("=== BROADCAST-SIZ PLAN ===")
res2.explain()
measure("step4 no broadcast", res2)

input("Enter basin")
spark.stop()