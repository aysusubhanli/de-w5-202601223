import glob, os, statistics, time
import duckdb
from common import *

spark = get_spark()
sc = spark.sparkContext
spark.conf.set("spark.sql.adaptive.enabled", "false")
df = clean(read_raw(spark))
total = df.count()


def measure(name, fn, runs=3):
    sc.setJobDescription(name)
    t = []
    for _ in range(runs):
        s = time.time()
        fn()
        t.append(time.time() - s)
    m = round(statistics.median(t), 2)
    print(name, [round(x, 2) for x in t], "median", m)
    return m


def noop(d):
    d.write.format("noop").mode("overwrite").save()


# ---------- 5. Skew ----------
spark.conf.set("spark.sql.shuffle.partitions", "200")
hot = df.groupBy("pickup_zone").count().orderBy(F.desc("count")).first()
hot_zone, hot_pct = hot["pickup_zone"], round(100 * hot["count"] / total, 2)
print("Skew zonasi:", hot_zone, "payi:", hot_pct, "%")


def dist_of(d):
    return (d.groupBy(F.spark_partition_id().alias("p")).count()
            .orderBy(F.desc("count")).limit(3).collect())


plain = df.repartition(200, "pickup_zone")
salted = df.withColumn("salt", (F.rand(1) * 16).cast("int")).repartition(200, "pickup_zone", "salt")
top_plain = [r["count"] for r in dist_of(plain)]
top_salt = [r["count"] for r in dist_of(salted)]
print("En boyuk partitionlar (saltsiz):", top_plain)
print("En boyuk partitionlar (salt):", top_salt)

a = plain.groupBy("pickup_zone").agg(F.count("*").alias("n"), F.sum("fare").alias("s"))
b = (salted.groupBy("pickup_zone", "salt").agg(F.count("*").alias("n"), F.sum("fare").alias("s"))
     .groupBy("pickup_zone").agg(F.sum("n").alias("n"), F.sum("s").alias("s")))
t_plain = measure("skew - saltsiz", lambda: noop(a))
t_salt = measure("skew - salting", lambda: noop(b))
zones_a = a.count()
same = (a.alias("a").join(b.alias("b"), "pickup_zone")
        .filter((F.col("a.n") == F.col("b.n")) & (F.abs(F.col("a.s") - F.col("b.s")) < 0.01)).count())
print("Eyni netice:", same, "/", zones_a)

print("\nUI:", sc.uiWebUrl, "-> Stages -> 'skew - saltsiz' ve 'skew - salting'")
input("Sekilleri cekin, sonra Enter basin")

# ---------- 6. Performance ----------
def two_aggs(d):
    noop(d.groupBy("pickup_zone").agg(F.sum("fare")))
    noop(d.groupBy("payment").agg(F.avg("distance_km")))


perf = {}
for p in (200, 8):
    spark.conf.set("spark.sql.shuffle.partitions", str(p))
    perf[p] = measure(f"shuffle={p}", lambda: two_aggs(df))

t_nocache = measure("cache yox", lambda: two_aggs(df))
cached = df.cache()
s = time.time(); cached.count(); t_fill = round(time.time() - s, 2)
t_cache = measure("cache var", lambda: two_aggs(cached))
cached.unpersist()

# ---------- 7. Data lake ----------
zones = spark.read.csv(f"zones_{SID}.csv", header=True, inferSchema=True)
res = (df.join(F.broadcast(zones), df.pickup_zone == zones.zone_id)
       .groupBy("district", F.to_date("pickup_ts").alias("day"))
       .agg(F.count("*").alias("trips"), F.round(F.sum("fare"), 2).alias("revenue"),
            F.round(F.avg("distance_km"), 3).alias("avg_km")))
sc.setJobDescription("data lake write")
res.repartition("day").write.mode("overwrite").partitionBy("day").parquet("lake")
n_dirs = len(glob.glob("lake/day=*"))
n_files = len(glob.glob("lake/day=*/*.parquet"))
print("Qovluq:", n_dirs, "Fayl:", n_files)
one = spark.read.parquet("lake").filter(F.col("day") == F.lit("2026-02-10").cast("date"))
plan = one._jdf.queryExecution().executedPlan().toString()
one.explain("formatted")
pruning = next((l.strip() for l in plan.splitlines() if "PartitionFilters" in l), plan)
start = pruning.find("PartitionFilters")
pruning = pruning[start:start + 200]

sql = f"""SELECT pickup_zone, count(*), sum(fare) FROM 'trips_{SID}/*.parquet'
          WHERE fare > 0 AND distance_km > 0 GROUP BY pickup_zone"""
t_duck = measure("DuckDB", lambda: duckdb.sql(sql).fetchall())
spark.conf.set("spark.sql.shuffle.partitions", "8")
t_spark = measure("Spark eyni sorgu", lambda: noop(df.groupBy("pickup_zone").agg(F.count("*"), F.sum("fare"))))

# ---------- Reports ----------
best = min(perf, key=perf.get)
report = f"""# Heftə 5 — PySpark, skew və data lake
Aysu Sübhanlı, ID {SID}. Kompüter: 22 məntiqi nüvə, 15.4 GB RAM, Windows.

## 1. Hazırlıq
Sətir sayı: 5 581 409, partition sayı: 20. Sxem: trip_id long, pickup_ts timestamp_ntz,
pickup_zone long, distance_km double, fare double, payment string.

## 2. Təmizləmə
- fare <= 0: 11 141 sətir; distance_km <= 0: 14 sətir; null: 0. Silindi: 11 155, qaldı: {total}.
- payment: "CARD " (1 396 019) və "card" (1 394 850) trim + lower ilə birləşdirildi. Python UDF yoxdur.

## 3. Join
Broadcast (BroadcastHashJoin): median 0.72 s. Broadcast-sız (SortMergeJoin): median 1.91 s.
Nəticə 1008 sətir, Spark SQL variantı ilə 1008 sətir uyğundur.

## 4. Skew
Skew zonası: {hot_zone}, payı {hot_pct}%.
Sadə groupBy map tərəfdə qismən aqreqasiya etdiyi üçün skew-u gizlədir, ona görə sətirlər
açar üzrə repartition edildi.

| Variant | Ən böyük 3 partition (sətir) | Median (s) |
|---|---|---|
| Saltsız | {top_plain} | {t_plain} |
| Salting (16) | {top_salt} | {t_salt} |

İki mərhələli aqreqasiya eyni nəticəni verdi: {same}/{zones_a} zona.

## 5. Performans (AQE söndürülüb, hər ölçmə 3 dəfə, median)
| Sınaq | Vaxt (s) |
|---|---|
| shuffle.partitions=200 | {perf[200]} |
| shuffle.partitions=8 | {perf[8]} |
| 2 aqreqasiya, cache yox | {t_nocache} |
| 2 aqreqasiya, cache var | {t_cache} |
| cache-i doldurmaq | {t_fill} |

## 6. Data lake
Gün üzrə partition: {n_dirs} qovluq, {n_files} Parquet faylı.
Bir günlük sorğunun planı: `{pruning}`

Eyni zona aqreqasiyası: DuckDB {t_duck} s, Spark {t_spark} s.
Nəticə: {"bu həcm üçün DuckDB kifayət edərdi" if t_duck <= t_spark else "bu ölçmədə Spark DuckDB-dən geri qalmadı"}.

## İstifadə etdiyim məsləhətlər
explain("formatted"), setJobDescription, spark_partition_id, DuckDB müqayisəsi.
"""
decisions = f"""# Qərar jurnalı
1. Shuffle partition sayı: {best}. Rədd edilən: {8 if best == 200 else 200}. Səbəb: ölçmə {perf[best]} s, digəri {perf[8 if best == 200 else 200]} s.
2. Join strategiyası: broadcast. Rədd edilən: SortMergeJoin. Səbəb: zona cədvəli kiçikdir, 0.72 s və 1.91 s.
3. Data lake partition açarı: day. Rədd edilən: pickup_zone. Səbəb: sorğu günə görə filtrləyir, zona üzrə paylanma isə skew-ludur.
"""
ai = """# AI istifadəsi
Claude (Anthropic) istifadə etdim: mühitin qurulması, xətaların həlli, step2-step4 və final.py
kodları, REPORT.md və DECISIONS.md qaralamaları. Kodu öz kompüterimdə işə saldım,
ölçmələr mənim kompüterimdə alınıb.
"""
for name, text in (("REPORT.md", report), ("DECISIONS.md", decisions), ("AI_USAGE.md", ai)):
    with open(name, "w", encoding="utf-8") as f:
        f.write(text)
print("HAZIR: REPORT.md, DECISIONS.md, AI_USAGE.md")
spark.stop()
