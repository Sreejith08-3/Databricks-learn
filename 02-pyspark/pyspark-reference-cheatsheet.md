# PySpark Formulas — Data Engineering Reference (Basic → Advanced)

## 1. Setup

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window

spark = SparkSession.builder \
    .appName("app_name") \
    .config("spark.sql.shuffle.partitions", "200") \
    .getOrCreate()
```

## 2. Reading Data

```python
df = spark.read.csv("path.csv", header=True, inferSchema=True)
df = spark.read.parquet("path.parquet")
df = spark.read.json("path.json")
df = spark.read.format("jdbc").option("url", jdbc_url).option("dbtable", "table").load()
df = spark.read.option("mergeSchema", "true").parquet("path/")
```

## 3. Writing Data

```python
df.write.mode("overwrite").parquet("out_path")
df.write.mode("append").partitionBy("date").parquet("out_path")
df.write.mode("overwrite").format("delta").save("out_path")
df.write.saveAsTable("db.table_name")
```

## 4. Schema & Inspection

```python
df.printSchema()
df.columns
df.dtypes
df.count()
df.show(5, truncate=False)
df.describe().show()
df.summary().show()
```

## 5. Selecting & Filtering

```python
df.select("col1", "col2")
df.select(F.col("col1").alias("new_name"))
df.filter(F.col("age") > 18)
df.where((F.col("age") > 18) & (F.col("city") == "Kochi"))
df.distinct()
df.dropDuplicates(["col1", "col2"])
```

## 6. Column Operations

```python
df.withColumn("new_col", F.col("a") + F.col("b"))
df.withColumnRenamed("old", "new")
df.drop("col1", "col2")
df.withColumn("flag", F.when(F.col("age") > 18, "adult").otherwise("minor"))
df.withColumn("upper_name", F.upper(F.col("name")))
df.withColumn("cast_col", F.col("age").cast(IntegerType()))
```

## 7. Null Handling

```python
df.na.drop()
df.na.drop(subset=["col1"])
df.na.fill(0)
df.na.fill({"col1": 0, "col2": "unknown"})
df.filter(F.col("col1").isNull())
df.filter(F.col("col1").isNotNull())
```

## 8. String Functions

```python
F.concat(F.col("a"), F.lit("_"), F.col("b"))
F.concat_ws("_", F.col("a"), F.col("b"))
F.substring(F.col("a"), 1, 3)
F.trim(F.col("a"))
F.regexp_replace(F.col("a"), "pattern", "repl")
F.split(F.col("a"), ",")
F.length(F.col("a"))
F.lower(F.col("a")) / F.upper(F.col("a"))
```

## 9. Date & Time Functions

```python
F.current_date()
F.current_timestamp()
F.to_date(F.col("a"), "yyyy-MM-dd")
F.to_timestamp(F.col("a"))
F.datediff(F.col("end"), F.col("start"))
F.date_add(F.col("a"), 7)
F.date_sub(F.col("a"), 7)
F.year(F.col("a")) / F.month(F.col("a")) / F.dayofmonth(F.col("a"))
F.date_format(F.col("a"), "yyyy-MM")
```

## 10. Aggregations

```python
df.groupBy("dept").agg(
    F.count("*").alias("cnt"),
    F.sum("salary").alias("total_salary"),
    F.avg("salary").alias("avg_salary"),
    F.max("salary").alias("max_salary"),
    F.min("salary").alias("min_salary"),
    F.countDistinct("emp_id").alias("distinct_emp")
)
```

## 11. Joins

```python
df1.join(df2, on="id", how="inner")
df1.join(df2, df1.id == df2.id, how="left")
df1.join(df2, on="id", how="right")
df1.join(df2, on="id", how="outer")
df1.join(df2, on="id", how="left_semi")   # exists filter
df1.join(df2, on="id", how="left_anti")   # not exists filter
F.broadcast(df2)   # broadcast join hint for small tables
```

## 12. Window Functions (Advanced)

```python
w = Window.partitionBy("dept").orderBy("salary")

df.withColumn("row_num", F.row_number().over(w))
df.withColumn("rank", F.rank().over(w))
df.withColumn("dense_rank", F.dense_rank().over(w))
df.withColumn("lag_val", F.lag("salary", 1).over(w))
df.withColumn("lead_val", F.lead("salary", 1).over(w))
df.withColumn("cum_sum", F.sum("salary").over(w.rowsBetween(Window.unboundedPreceding, Window.currentRow)))
df.withColumn("moving_avg", F.avg("salary").over(w.rowsBetween(-2, 0)))
```

## 13. Pivot / Unpivot

```python
df.groupBy("dept").pivot("year").sum("salary")

# unpivot (stack)
df.selectExpr("id", "stack(2, 'jan', jan, 'feb', feb) as (month, value)")
```

## 14. UDFs (User Defined Functions)

```python
from pyspark.sql.functions import udf

def custom_fn(x):
    return x.upper() if x else None

custom_udf = udf(custom_fn, StringType())
df.withColumn("upper_col", custom_udf(F.col("name")))

# Pandas UDF (vectorized, faster)
from pyspark.sql.functions import pandas_udf
import pandas as pd

@pandas_udf(StringType())
def upper_pd(s: pd.Series) -> pd.Series:
    return s.str.upper()
```

## 15. Complex Types (Struct, Array, Map)

```python
df.withColumn("arr_col", F.array("col1", "col2"))
df.withColumn("first_elem", F.col("arr_col")[0])
df.withColumn("exploded", F.explode(F.col("arr_col")))
df.withColumn("struct_col", F.struct("col1", "col2"))
df.withColumn("map_col", F.create_map(F.lit("k1"), F.col("col1")))
df.withColumn("json_col", F.to_json(F.struct("col1", "col2")))
df.withColumn("parsed", F.from_json(F.col("json_col"), schema))
```

## 16. Performance & Optimization

```python
df.repartition(200)
df.repartition(10, "col1")
df.coalesce(1)
df.cache()
df.persist(StorageLevel.MEMORY_AND_DISK)
df.unpersist()
spark.conf.set("spark.sql.shuffle.partitions", "100")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760")

df.explain(True)          # physical/logical plan
df.explain(mode="formatted")
```

## 17. Partitioning Strategies

```python
df.write.partitionBy("year", "month").parquet("out_path")
spark.sql("MSCK REPAIR TABLE db.table_name")   # sync partitions in Hive metastore
```

## 18. Delta Lake (Advanced Data Engineering)

```python
from delta.tables import DeltaTable

deltaTable = DeltaTable.forPath(spark, "path")

deltaTable.alias("t").merge(
    source=df.alias("s"),
    condition="t.id = s.id"
).whenMatchedUpdateAll() \
 .whenNotMatchedInsertAll() \
 .execute()

deltaTable.delete("id = 5")
deltaTable.update(condition="id = 5", set={"status": "'inactive'"})

deltaTable.history().show()          # time travel audit
spark.read.format("delta").option("versionAsOf", 0).load("path")
```

## 19. Streaming (Structured Streaming)

```python
stream_df = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", "host:9092") \
    .option("subscribe", "topic") \
    .load()

query = stream_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .trigger(processingTime="10 seconds") \
    .start()

query.awaitTermination()
```

## 20. Spark SQL (Direct SQL Usage)

```python
df.createOrReplaceTempView("tmp_table")
spark.sql("SELECT dept, AVG(salary) FROM tmp_table GROUP BY dept").show()
```

## 21. Handling Skew / Salting (Advanced)

```python
df = df.withColumn("salt", (F.rand() * 10).cast("int"))
df.groupBy("key", "salt").agg(F.sum("val").alias("partial_sum")) \
  .groupBy("key").agg(F.sum("partial_sum").alias("total"))
```

## 22. Common Data Quality Checks

```python
df.filter(F.col("id").isNull()).count()
df.groupBy("id").count().filter("count > 1")   # duplicate check
df.select([F.count(F.when(F.col(c).isNull(), c)).alias(c) for c in df.columns]).show()
```

## 23. Useful RDD-Level Ops (Legacy/Low-level)

```python
rdd = df.rdd
rdd.map(lambda row: row.asDict())
rdd.flatMap(lambda x: x)
rdd.reduceByKey(lambda a, b: a + b)
```

## 24. Spark SQL — Only the Spark-Specific Stuff (if you already know standard SQL)

Standard SQL (SELECT, JOIN, GROUP BY, WHERE, CTEs, CASE WHEN, subqueries, window functions) works as-is in Spark SQL. No need to relearn those. Below is only what's *different* or *extra* in Spark SQL.

```sql
-- Explain plan (not standard SQL)
EXPLAIN SELECT * FROM tmp_table WHERE dept = 'IT';
EXPLAIN FORMATTED SELECT * FROM tmp_table WHERE dept = 'IT';

-- Caching
CACHE TABLE tmp_table;
UNCACHE TABLE tmp_table;

-- Lateral view + explode (unpack array/map columns) -- no plain-SQL equivalent
SELECT id, exploded_val
FROM tmp_table
LATERAL VIEW explode(arr_col) AS exploded_val;

SELECT id, pos, val
FROM tmp_table
LATERAL VIEW posexplode(arr_col) AS pos, val;

-- Hive-style aggregate helpers
SELECT dept, collect_list(name) FROM tmp_table GROUP BY dept;
SELECT dept, collect_set(name) FROM tmp_table GROUP BY dept;

-- stack() -- unpivot columns to rows
SELECT id, stack(2, 'jan', jan, 'feb', feb) AS (month, value) FROM tmp_table;

-- Partition management (Hive metastore sync) -- Spark/Hive-specific
MSCK REPAIR TABLE db.table_name;
SHOW PARTITIONS db.table_name;
ALTER TABLE db.table_name DROP PARTITION (year=2024, month=1);

-- Broadcast join hint
SELECT /*+ BROADCAST(t2) */ t1.*, t2.name
FROM t1 JOIN t2 ON t1.id = t2.id;

-- Other join hints
SELECT /*+ MERGE(t1, t2) */ * FROM t1 JOIN t2 ON t1.id = t2.id;
SELECT /*+ SHUFFLE_HASH(t2) */ * FROM t1 JOIN t2 ON t1.id = t2.id;

-- Stats for cost-based optimizer
ANALYZE TABLE db.table_name COMPUTE STATISTICS;
ANALYZE TABLE db.table_name COMPUTE STATISTICS FOR COLUMNS col1, col2;

-- Delta Lake time travel (if using Delta)
SELECT * FROM db.table_name VERSION AS OF 3;
SELECT * FROM db.table_name TIMESTAMP AS OF '2024-01-01';
DESCRIBE HISTORY db.table_name;

-- Backtick column/table names with special chars or reserved words
SELECT `first name`, `order` FROM tmp_table;

-- Temp views vs global temp views
CREATE OR REPLACE TEMP VIEW v1 AS SELECT * FROM tmp_table;
CREATE OR REPLACE GLOBAL TEMP VIEW v2 AS SELECT * FROM tmp_table;  -- accessible across sessions via global_temp.v2

-- DDL specific to Spark
CREATE TABLE db.table_name USING PARQUET PARTITIONED BY (year, month) AS SELECT * FROM tmp_table;
```

**Skip re-teaching (identical to standard SQL):** basic `SELECT`, all `JOIN` types, `GROUP BY`/`HAVING`, `CASE WHEN`, subqueries, CTEs (`WITH`), standard window functions (`ROW_NUMBER()`, `RANK()`, etc.), set ops (`UNION`, `INTERSECT`, `EXCEPT`).

