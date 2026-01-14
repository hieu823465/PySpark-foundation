"""
Shared utilities for PySpark 101 Learning Project.

This module contains helper functions used across all examples.
"""

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, 
    DoubleType, DateType, TimestampType, ArrayType, MapType
)
import logging
import os


def get_spark_session(
    app_name: str = "PySpark101",
    master: str = "local[*]",
    log_level: str = "WARN",
    configs: dict = None
) -> SparkSession:
    """
    Create or get existing SparkSession with common configurations.
    
    Args:
        app_name: Name of the Spark application
        master: Spark master URL (local[*] uses all cores)
        log_level: Log level (WARN, ERROR, INFO, DEBUG)
        configs: Additional Spark configurations as dict
    
    Returns:
        SparkSession instance
    
    Example:
        >>> spark = get_spark_session("MyApp", configs={"spark.sql.shuffle.partitions": "50"})
    """
    builder = SparkSession.builder \
        .appName(app_name) \
        .master(master) \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.driver.memory", "2g")
    
    # Add custom configurations
    if configs:
        for key, value in configs.items():
            builder = builder.config(key, value)
    
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(log_level)
    
    return spark


def get_project_root() -> str:
    """Get the root directory of the project."""
    return os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def get_data_dir() -> str:
    """Get the data directory path."""
    return os.path.join(get_project_root(), "data")


def print_separator(title: str = "", char: str = "=", width: int = 70) -> None:
    """Print a visual separator for output sections."""
    if title:
        padding = (width - len(title) - 2) // 2
        print(f"\n{char * padding} {title} {char * padding}")
    else:
        print(f"\n{char * width}")


def show_df_info(df, name: str = "DataFrame", num_rows: int = 5) -> None:
    """
    Display comprehensive DataFrame information.
    
    Args:
        df: Spark DataFrame
        name: Descriptive name for the DataFrame
        num_rows: Number of rows to display
    """
    print_separator(name)
    print(f"📊 Schema:")
    df.printSchema()
    print(f"\n📈 Statistics:")
    print(f"   Rows: {df.count()}")
    print(f"   Columns: {len(df.columns)}")
    print(f"   Partitions: {df.rdd.getNumPartitions()}")
    print(f"\n📋 Sample Data ({num_rows} rows):")
    df.show(num_rows, truncate=False)


def explain_plan(df, extended: bool = True) -> None:
    """
    Show query execution plan with explanation.
    
    Args:
        df: Spark DataFrame
        extended: If True, show all plan details
    """
    print_separator("Query Execution Plan")
    if extended:
        df.explain("extended")
    else:
        df.explain()


def create_sample_employee_df(spark: SparkSession):
    """Create a sample employee DataFrame for demonstrations."""
    data = [
        (1, "Alice", "Engineering", 95000, "2020-01-15"),
        (2, "Bob", "Engineering", 85000, "2019-03-20"),
        (3, "Charlie", "Sales", 75000, "2021-06-01"),
        (4, "Diana", "Sales", 82000, "2018-09-10"),
        (5, "Eve", "HR", 65000, "2022-02-28"),
        (6, "Frank", "Engineering", 105000, "2017-07-12"),
        (7, "Grace", "Marketing", 72000, "2020-11-05"),
        (8, "Henry", "Engineering", 92000, "2019-08-22"),
        (9, "Ivy", "Sales", 78000, "2021-01-30"),
        (10, "Jack", "HR", 68000, "2020-04-18"),
    ]
    
    schema = StructType([
        StructField("id", IntegerType(), False),
        StructField("name", StringType(), False),
        StructField("department", StringType(), False),
        StructField("salary", IntegerType(), False),
        StructField("hire_date", StringType(), False),
    ])
    
    return spark.createDataFrame(data, schema)


def create_sample_department_df(spark: SparkSession):
    """Create a sample department DataFrame for join demonstrations."""
    data = [
        ("Engineering", "Building A", 50),
        ("Sales", "Building B", 30),
        ("HR", "Building A", 10),
        ("Marketing", "Building C", 20),
        ("Finance", "Building B", 15),  # No employees yet
    ]
    
    schema = StructType([
        StructField("department", StringType(), False),
        StructField("location", StringType(), False),
        StructField("budget_millions", IntegerType(), False),
    ])
    
    return spark.createDataFrame(data, schema)


def create_sample_sales_df(spark: SparkSession):
    """Create a sample sales DataFrame for window function demonstrations."""
    from datetime import date
    
    data = [
        (1, "2024-01-01", "Electronics", 1500.00),
        (1, "2024-01-15", "Electronics", 2200.00),
        (1, "2024-02-01", "Clothing", 450.00),
        (2, "2024-01-05", "Electronics", 3100.00),
        (2, "2024-01-20", "Furniture", 1800.00),
        (2, "2024-02-10", "Electronics", 980.00),
        (3, "2024-01-03", "Clothing", 620.00),
        (3, "2024-01-25", "Electronics", 1450.00),
        (3, "2024-02-05", "Clothing", 890.00),
        (4, "2024-01-10", "Furniture", 2850.00),
        (4, "2024-02-01", "Electronics", 1200.00),
        (5, "2024-01-08", "Clothing", 380.00),
        (5, "2024-01-22", "Furniture", 4200.00),
        (5, "2024-02-15", "Electronics", 750.00),
    ]
    
    schema = StructType([
        StructField("salesperson_id", IntegerType(), False),
        StructField("sale_date", StringType(), False),
        StructField("category", StringType(), False),
        StructField("amount", DoubleType(), False),
    ])
    
    return spark.createDataFrame(data, schema)


# Interview tip constants
INTERVIEW_TIPS = {
    "lazy_evaluation": """
    💡 INTERVIEW TIP: Lazy Evaluation
    Spark uses lazy evaluation - transformations are only computed when an action is called.
    This allows Spark to optimize the entire query plan before execution.
    Actions: collect(), count(), show(), write(), take(), first()
    Transformations: select(), filter(), groupBy(), join(), etc.
    """,
    
    "shuffle": """
    💡 INTERVIEW TIP: Shuffle Operations
    Shuffles are expensive! They move data across the cluster.
    Operations causing shuffle: groupBy, join, distinct, repartition, orderBy
    Minimize shuffles by:
    - Using broadcast joins for small tables
    - Pre-partitioning data
    - Using reduceByKey instead of groupByKey (RDD)
    """,
    
    "partitioning": """
    💡 INTERVIEW TIP: Partitioning
    Good partitioning is crucial for performance:
    - Too few partitions: underutilized parallelism, possible OOM
    - Too many partitions: overhead from task scheduling
    Rule of thumb: 2-4 partitions per CPU core
    Ideal partition size: 128MB - 256MB
    """,
    
    "caching": """
    💡 INTERVIEW TIP: Caching
    Cache DataFrames that are reused multiple times.
    cache() = MEMORY_AND_DISK (default in DataFrame API)
    persist() allows specifying storage level
    ALWAYS unpersist() when done to free memory!
    """
}


def show_interview_tip(topic: str) -> None:
    """Display an interview tip for the given topic."""
    if topic in INTERVIEW_TIPS:
        print(INTERVIEW_TIPS[topic])
    else:
        print(f"No tip found for topic: {topic}")
        print(f"Available topics: {list(INTERVIEW_TIPS.keys())}")
