# PySpark 101 - Mastering Big Data Processing

A comprehensive, hands-on PySpark learning project designed for interview preparation, covering basics through enterprise-grade techniques.

## 🎯 What You'll Learn

| Module | Topics | Difficulty |
|--------|--------|------------|
| 01_foundations | SparkSession, RDDs, DataFrames, Schemas | ⭐ Beginner |
| 02_data_operations | Transformations, Joins, Window Functions | ⭐⭐ Intermediate |
| 03_sql_and_catalyst | Spark SQL, UDFs, Query Optimization | ⭐⭐ Intermediate |
| 04_performance | Partitioning, Caching, Broadcast, Skew Handling | ⭐⭐⭐ Advanced |
| 05_advanced | Streaming, Delta Lake, Memory Tuning | ⭐⭐⭐ Advanced |
| 06_enterprise | Pipeline Patterns, Testing, Monitoring | ⭐⭐⭐⭐ Expert |

## 🚀 Quick Start (Docker)

### Prerequisites
- Docker and Docker Compose installed

### Run with Docker (Recommended)

```bash
# Navigate to project
cd c:\Hieu\pyspark

# Build the container
docker compose build

# Start interactive shell
docker compose run --rm pyspark

# Inside container, run any module:
python 01_foundations/01_spark_session.py
python 02_data_operations/03_joins_masterclass.py

# Or run directly from host:
docker compose run --rm pyspark python 01_foundations/01_spark_session.py
```

### Optional: Jupyter Notebook

```bash
# Start Jupyter Lab
docker compose --profile jupyter up jupyter

# Open http://localhost:8888 in browser
```

### Local Installation (Alternative)

If you prefer local setup:
```bash
# Requires Java 8/11/17 installed
pip install -r requirements.txt
python 01_foundations/01_spark_session.py
```

## 📁 Project Structure

```
pyspark/
├── data/                      # Sample datasets
├── 01_foundations/            # Basics: Session, RDD, DataFrame
├── 02_data_operations/        # Transformations, Joins, Windows
├── 03_sql_and_catalyst/       # SQL, UDFs, Optimizer
├── 04_performance/            # Optimization techniques
├── 05_advanced/               # Streaming, Delta, Memory
├── 06_enterprise/             # Production patterns
├── interview_questions/       # Coding challenges & theory
└── utils/                     # Shared utilities
```

## 🎓 Learning Path

### Week 1: Foundations
1. `01_foundations/01_spark_session.py` - Understand Spark architecture
2. `01_foundations/02_rdd_basics.py` - Master low-level RDD operations
3. `01_foundations/03_dataframe_basics.py` - DataFrame API essentials
4. `01_foundations/04_schema_and_types.py` - Define robust schemas

### Week 2: Data Mastery
1. `02_data_operations/01_read_write_formats.py` - All data formats
2. `02_data_operations/02_transformations.py` - Core transformations
3. `02_data_operations/03_joins_masterclass.py` - All 7 join types
4. `02_data_operations/04_window_functions.py` - Analytics at scale

### Week 3: SQL & Optimization
1. `03_sql_and_catalyst/` - SQL queries and UDFs
2. `04_performance/01_partitioning.py` - Partitioning strategies
3. `04_performance/04_broadcast_joins.py` - Join optimization
4. `04_performance/06_handling_skew.py` - Data skew solutions

### Week 4: Production Ready
1. `05_advanced/` - Streaming and Delta Lake
2. `06_enterprise/` - Testing and monitoring
3. `interview_questions/` - Practice problems

## 💡 Key Concepts Cheat Sheet

### Lazy Evaluation
Transformations are recorded but not executed until an action is called.

### Shuffle Operations (Expensive!)
- `groupBy`, `join`, `distinct`, `repartition`
- Always minimize shuffles in production

### Memory Hierarchy
```
MEMORY_ONLY → MEMORY_AND_DISK → DISK_ONLY
     ↓
Fastest, but may cause OOM if data doesn't fit
```

### Partition Rule of Thumb
```
Ideal partitions = Total cores × 2 to 4
Ideal partition size = 128MB to 256MB
```

## 🔧 Configuration Tips

```python
spark = SparkSession.builder \
    .appName("MyApp") \
    .config("spark.sql.shuffle.partitions", "200") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
    .getOrCreate()
```

## 📚 Additional Resources

- [Apache Spark Documentation](https://spark.apache.org/docs/latest/)
- [Delta Lake Documentation](https://docs.delta.io/)
- [Spark: The Definitive Guide](https://www.oreilly.com/library/view/spark-the-definitive/9781491912201/)

## 📝 License

MIT License - Feel free to use for learning and interviews!
