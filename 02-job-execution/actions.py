
import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable

from pyspark.sql import SparkSession


spark = (
    SparkSession.builder
    .appName("SparkInternalsLesson04")
    .master("local[4]")
    .getOrCreate()
)

try:

    orders_data = [
        (1001, "C101", "Laptop", 55000),
        (1002, "C102", "Mouse", 800),
        (1003, "C103", "Mobile", 25000),
        (1004, "C101", "Keyboard", 1500),
        (1005, "C104", "Monitor", 12000)
    ]

    orders = spark.createDataFrame(
        orders_data,
        ["order_id", "customer_id", "product", "order_amount"]
    )

    # Transformations
    filtered_orders = orders.filter(
        orders.order_amount > 10000
    )

    selected_orders = filtered_orders.select(
        "order_id",
        "customer_id",
        "product"
    )

    print("\n========== ACTION 1: COUNT ==========")
    
    print("\n========== COUNT EXECUTION PLAN ==========")
    
    print("Shuffle partitions:",
      spark.conf.get("spark.sql.shuffle.partitions"))
      
    selected_orders.agg(
        {"order_id": "count"}
    ).explain("formatted")

    total_orders = selected_orders.count()

    print("Total qualifying orders:", total_orders)


    print("\n========== ACTION 2: SHOW ==========")

    selected_orders.show()
    input("\nPress Enter after inspecting Spark UI...")

finally:
    spark.stop()
