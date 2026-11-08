
import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable

from pyspark.sql import SparkSession


spark = (
    SparkSession.builder
    .appName("SparkInternalsLesson05")
    .master("local[4]")
    .getOrCreate()
)

try:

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
        (1008, "C106", "Camera", 42000)
    ]

    orders = spark.createDataFrame(
        orders_data,
        ["order_id", "customer_id", "product", "order_amount"]
    )

    print("\n========== STEP 1: SOURCE CREATED ==========")
    print("Retail orders DataFrame created")


    # --------------------------------------------------
    # 2. Define transformations
    # --------------------------------------------------

    print("\n========== STEP 2: TRANSFORMATIONS ==========")

    filtered_orders = orders.filter(
        orders.order_amount > 10000
    )

    print("Filter transformation defined")

    selected_orders = filtered_orders.select(
        "order_id",
        "product",
        "order_amount"
    )

    print("Select transformation defined")

    expensive_orders = selected_orders.filter(
        selected_orders.order_amount > 20000
    )

    print("Second filter transformation defined")


    # --------------------------------------------------
    # 3. Inspect the plan before action
    # --------------------------------------------------

    print("\n========== STEP 3: PLAN BEFORE ACTION ==========")

    expensive_orders.explain("formatted")


    # --------------------------------------------------
    # 4. Trigger execution
    # --------------------------------------------------

    print("\n========== STEP 4: ACTION ==========")

    result_count = expensive_orders.count()

    print("Qualifying orders:", result_count)


    # --------------------------------------------------
    # 5. Display final data
    # --------------------------------------------------

    print("\n========== STEP 5: SHOW RESULTS ==========")

    expensive_orders.show()


finally:
    spark.stop()
