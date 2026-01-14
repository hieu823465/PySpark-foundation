# PySpark Interview Theory - Top 50 Questions

## 📚 Core Concepts

### Q1: What is Apache Spark?
Distributed computing framework for large-scale data processing. Key features:
- **In-memory computing** - 100x faster than MapReduce
- **Unified engine** - Batch, streaming, ML, SQL
- **Lazy evaluation** - Optimizes before execution
- **Fault tolerant** - Via RDD lineage

### Q2: Explain Spark Architecture
```
Driver Program
    ↓
Cluster Manager (YARN/K8s/Standalone)
    ↓
Executor 1    Executor 2    Executor N
  [Task]        [Task]        [Task]
  [Task]        [Task]        [Task]
```
- **Driver**: Orchestrates execution, holds SparkContext
- **Executor**: JVM process running tasks
- **Task**: Unit of work on one partition

### Q3: RDD vs DataFrame vs Dataset
| Feature | RDD | DataFrame | Dataset |
|---------|-----|-----------|---------|
| Type Safety | Yes | No | Yes |
| Optimization | No | Catalyst | Catalyst |
| Schema | No | Yes | Yes |
| API | Low-level | SQL-like | OOP |
| Performance | Slowest | Fast | Fast |

**Use DataFrame** for most cases. Use RDD only for unstructured data or fine-grained control.

### Q4: What is Lazy Evaluation?
Transformations are NOT executed immediately. Spark builds a DAG (Directed Acyclic Graph) and executes only when an **action** is called.

**Benefits:**
- Query optimization across entire pipeline
- Predicate pushdown
- Column pruning

### Q5: Transformations vs Actions
| Transformations (Lazy) | Actions (Trigger) |
|------------------------|-------------------|
| map, filter, select | collect, count |
| groupBy, join | show, write |
| withColumn | first, take |

---

## 🔧 Performance & Optimization

### Q6: What causes Shuffle?
Operations that redistribute data across partitions:
- `groupBy`, `reduceByKey`
- `join` (except broadcast)
- `distinct`, `repartition`
- `orderBy`

**Shuffles are expensive!** Minimize them.

### Q7: How to optimize joins?
1. **Broadcast Join** - Small table broadcast to all nodes
2. **Partition data** - Co-locate join keys
3. **Filter early** - Reduce data before join
4. **Use AQE** - Dynamic optimization

### Q8: Broadcast Join
When one table is small (< 10MB default):
```python
from pyspark.sql.functions import broadcast
df1.join(broadcast(small_df), "key")
```
Avoids shuffle of the large table.

### Q9: What is Data Skew?
Uneven data distribution where one partition has much more data:
- One task runs forever
- Other executors idle
- Possible OOM

**Solutions:**
- Salting (add random suffix to keys)
- Broadcast join
- AQE skew handling

### Q10: repartition vs coalesce
| repartition | coalesce |
|-------------|----------|
| Can increase/decrease | Only decrease |
| Full shuffle | No shuffle |
| Even distribution | May be uneven |

Use **coalesce** before writing to reduce files.

### Q11: When to Cache?
Cache when DataFrame is:
- Reused multiple times
- Result of expensive computation
- Used in iterative algorithms

```python
df.cache()  # = persist(MEMORY_AND_DISK)
df.count()  # Materialize
# ... use df multiple times ...
df.unpersist()  # Free memory!
```

### Q12: Partition Guidelines
- **2-4 partitions per CPU core**
- **128-256 MB per partition**
- **spark.sql.shuffle.partitions** = 200 (default, often too high)

---

## 💾 Data Formats

### Q13: Why Parquet?
- **Columnar** - Reads only needed columns
- **Compressed** - Smaller storage
- **Schema** - Embedded in file
- **Predicate pushdown** - Filters at read time

### Q14: Delta Lake vs Parquet
| Feature | Parquet | Delta |
|---------|---------|-------|
| ACID | ❌ | ✅ |
| Time Travel | ❌ | ✅ |
| UPDATE/DELETE | ❌ | ✅ |
| Schema Evolution | Limited | ✅ |

### Q15: Schema Inference
**Don't use inferSchema in production!**
- Reads data twice
- May guess wrong types
- Slow for large files

Always define explicit schema.

---

## 🔄 Streaming

### Q16: Structured Streaming Basics
```python
spark.readStream
    .format("kafka")
    .load()
    .writeStream
    .format("delta")
    .start()
```

### Q17: Output Modes
- **Append**: New rows only (no aggregations)
- **Complete**: Full result each time
- **Update**: Only changed rows

### Q18: Watermarks
Handle late data by specifying how long to wait:
```python
df.withWatermark("timestamp", "10 minutes")
```
Data arriving after watermark is dropped.

---

## 🧠 Advanced Concepts

### Q19: Catalyst Optimizer
Query optimization engine that:
1. Parses SQL/DataFrame to logical plan
2. Analyzes (resolve names, types)
3. Optimizes (predicate pushdown, etc.)
4. Generates physical plan

### Q20: Adaptive Query Execution (AQE)
Spark 3.0+ runtime optimization:
- **Dynamic partition coalescing**
- **Skew join handling**
- **Join strategy switching**

```python
spark.conf.set("spark.sql.adaptive.enabled", "true")
```

### Q21: UDF Performance
**Python UDF**: Slow (serialization overhead)
**Pandas UDF**: 10-100x faster (vectorized, Arrow)
**Built-in functions**: Fastest

Always prefer built-in functions when possible.

### Q22: reduceByKey vs groupByKey
| reduceByKey | groupByKey |
|-------------|------------|
| Map-side combine | No combine |
| Less shuffle | More shuffle |
| Memory efficient | Can OOM |

**Always prefer reduceByKey** (or agg in DataFrames).

---

## 📊 Common Patterns

### Q23: Top N per Group
```python
window = Window.partitionBy("group").orderBy(desc("value"))
df.withColumn("rank", row_number().over(window))
  .filter(col("rank") <= N)
```

### Q24: Deduplicate Records
```python
window = Window.partitionBy("id").orderBy(desc("updated_at"))
df.withColumn("rn", row_number().over(window))
  .filter(col("rn") == 1)
```

### Q25: Running Total
```python
window = Window.partitionBy("user").orderBy("date") \
    .rowsBetween(Window.unboundedPreceding, Window.currentRow)
df.withColumn("running_sum", sum("amount").over(window))
```

---

## 🛠 Troubleshooting

### Q26: Common OOM Causes
1. **collect() on large data** - Use write instead
2. **Skewed data** - Use salting
3. **Too few partitions** - Increase parallelism
4. **Large broadcast** - Reduce broadcast threshold

### Q27: How to Debug Slow Jobs?
1. Check Spark UI (port 4040)
2. Look for skewed tasks
3. Examine query plan: `df.explain("extended")`
4. Check shuffle read/write sizes
5. Look for spill to disk

### Q28: Small Files Problem
Too many output files hurt downstream reads.
```python
df.coalesce(10).write.parquet(path)  # Reduce files
# Or use Delta OPTIMIZE
```

---

## 🏢 Enterprise Patterns

### Q29: Medallion Architecture
```
Bronze → Silver → Gold
(Raw)   (Cleaned) (Aggregated)
```
- **Bronze**: Raw ingestion, minimal processing
- **Silver**: Cleaned, deduplicated, typed
- **Gold**: Business-level aggregates

### Q30: Slowly Changing Dimensions
Use Delta Lake MERGE for SCD Type 2:
```python
delta_table.merge(updates, "target.id = source.id")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
```

---

## Quick Reference

### Memory Settings
```
spark.driver.memory = 2g
spark.executor.memory = 4g
spark.executor.cores = 4
spark.sql.shuffle.partitions = 200
```

### Common Configurations
```python
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10MB")
spark.conf.set("spark.sql.shuffle.partitions", "100")
```
