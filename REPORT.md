# Heftə 5 — PySpark, skew və data lake
Aysu Sübhanlı, ID 202601223. Kompüter: 22 məntiqi nüvə, 15.4 GB RAM, Windows.

## 1. Hazırlıq
Sətir sayı: 5 581 409, partition sayı: 20. Sxem: trip_id long, pickup_ts timestamp_ntz,
pickup_zone long, distance_km double, fare double, payment string.

## 2. Təmizləmə
- fare <= 0: 11 141 sətir; distance_km <= 0: 14 sətir; null: 0. Silindi: 11 155, qaldı: 5570254.
- payment: "CARD " (1 396 019) və "card" (1 394 850) trim + lower ilə birləşdirildi. Python UDF yoxdur.

## 3. Join
Broadcast (BroadcastHashJoin): median 0.72 s. Broadcast-sız (SortMergeJoin): median 1.91 s.
Nəticə 1008 sətir, Spark SQL variantı ilə 1008 sətir uyğundur.

## 4. Skew
Skew zonası: 33, payı 38.41%.
Sadə groupBy map tərəfdə qismən aqreqasiya etdiyi üçün skew-u gizlədir, ona görə sətirlər
açar üzrə repartition edildi.

| Variant | Ən böyük 3 partition (sətir) | Median (s) |
|---|---|---|
| Saltsız | [2187921, 72908, 72755] | 1.38 |
| Salting (16) | [154799, 154693, 154627] | 4.47 |

İki mərhələli aqreqasiya eyni nəticəni verdi: 143/143 zona.

## 5. Performans (AQE söndürülüb, hər ölçmə 3 dəfə, median)
| Sınaq | Vaxt (s) |
|---|---|
| shuffle.partitions=200 | 1.13 |
| shuffle.partitions=8 | 0.74 |
| 2 aqreqasiya, cache yox | 0.75 |
| 2 aqreqasiya, cache var | 0.85 |
| cache-i doldurmaq | 4.06 |

## 6. Data lake
Gün üzrə partition: 84 qovluq, 84 Parquet faylı.
Bir günlük sorğunun planı: `PartitionFilters: [isnotnull(day#1788), (day#1788 = 2026-02-10)], PushedFilters: [], ReadSchema: struct<district:string,trips:bigint,revenue:double,avg_km:double>`

Eyni zona aqreqasiyası: DuckDB 0.09 s, Spark 0.9 s.
Nəticə: bu həcm üçün DuckDB kifayət edərdi.

## İstifadə etdiyim məsləhətlər
explain("formatted"), setJobDescription, spark_partition_id, DuckDB müqayisəsi.

## Spark UI (skew, saltsiz)
200 task: median 32 ms, max 0.8 s; en boyuk task 2 187 921 setir oxuyub (screenshots/skew_plain.png).

## Ne oyrendim
- spark_partition_id: skew-u vaxtla yanasi setir sayi ile de gormek olur.
- setJobDescription: Spark UI-da hansi job-un hansi addima aid oldugu derhal bilinir.
