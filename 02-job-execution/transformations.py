
import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable

from pyspark.sql import SparkSession


spark = (
    SparkSession.builder
    .appName("SparkInternalsLesson03")
    .master("local[4]")
    .getOrCreate()
)

try:

    # --------------------------------------------------
    # 1. Create sample retail orders
    # --------------------------------------------------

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

    print("\nOriginal orders DataFrame created")


    # --------------------------------------------------
    # 2. Transformation 1: Filter
    # --------------------------------------------------

    filtered_orders = orders.filter(
        orders.order_amount > 10000
    )

    print("Filter transformation defined")


    # --------------------------------------------------
    # 3. Transformation 2: Select
    # --------------------------------------------------

    selected_orders = filtered_orders.select(
        "order_id",
        "customer_id",
        "product",
        "order_amount"
    )

    print("Select transformation defined")


    # --------------------------------------------------
    # 4. Inspect execution plan
    # --------------------------------------------------

    print("\n========== EXECUTION PLAN ==========")

    selected_orders.explain("formatted")


    print("\nNo action has been called yet.")

finally:
    spark.stop()
