
import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql.functions import sum as spark_sum


spark = (
    SparkSession.builder
    .appName("SparkInternalsLesson06")
    .master("local[4]")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.adaptive.enabled", "false")
    .getOrCreate()
)

try:

    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    # --------------------------------------------------
    # 1. Create retail orders
    # --------------------------------------------------

    orders_data = [
        (1001, "C101", "Laptop", 55000),
        (1002, "C102", "Mouse", 800),
        (1003, "C103", "Mobile", 25000),
        (1004, "C101", "Keyboard", 1500),
        (1005, "C104", "Monitor", 12000),
        (1006, "C105", "Headphones", 3000),
        (1007, "C102", "Tablet", 18000),
        (1008, "C106", "Camera", 42000),
        (1009, "C107", "Laptop", 60000),
        (1010, "C108", "Mobile", 22000),
        (1011, "C109", "Monitor", 15000),
        (1012, "C110", "Camera", 38000)
    ]

    orders = spark.createDataFrame(
        orders_data,
        ["order_id", "customer_id", "product", "order_amount"]
    )

    print("\n========== SOURCE ==========")
    print("Input partitions:", orders.rdd.getNumPartitions())


    # --------------------------------------------------
    # 2. Define transformations
    # --------------------------------------------------

    print("\n========== TRANSFORMATIONS ==========")

    filtered_orders = orders.filter(
        orders.order_amount > 10000
    )

    selected_orders = filtered_orders.select(
        "product",
        "order_amount"
    )

    sales_by_product = (
        selected_orders
        .groupBy("product")
        .agg(
            spark_sum("order_amount").alias("total_sales")
        )
    )

    print("Filter defined")
    print("Select defined")
    print("GroupBy and aggregation defined")


    # --------------------------------------------------
    # 3. Inspect execution plan
    # --------------------------------------------------

    print("\n========== PHYSICAL PLAN ==========")

    sales_by_product.explain("formatted")


    # --------------------------------------------------
    # 4. Trigger execution
    # --------------------------------------------------

    print("\n========== ACTION: SHOW ==========")

    sales_by_product.show()


finally:
    spark.stop()
