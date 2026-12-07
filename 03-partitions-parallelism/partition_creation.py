
import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable

from pyspark.sql import SparkSession


spark = (
    SparkSession.builder
    .appName("SparkInternalsLesson07")
    .master("local[4]")
    .getOrCreate()
)

try:

    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    # ---------------------------------------
    # Experiment 1: RDD partition creation
    # ---------------------------------------

    orders = list(range(1001, 1013))

    orders_rdd = sc.parallelize(orders, 4)

    print("\n========== RDD PARTITIONS ==========")

    print("Number of partitions:", orders_rdd.getNumPartitions())

    print("Records per partition:")

    partition_data = (
        orders_rdd
        .mapPartitionsWithIndex(
            lambda partition_id, records: [
                (partition_id, list(records))
            ]
        )
        .collect()
    )

    for partition_id, records in partition_data:
        print(f"Partition {partition_id}: {records}")

    # ---------------------------------------
    # Experiment 2: DataFrame partition count
    # ---------------------------------------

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

    orders_df = spark.createDataFrame(
        orders_data,
        ["order_id", "customer_id", "product", "amount"]
    )

    print("\n========== DATAFRAME PARTITIONS ==========")

    print("Number of partitions:", orders_df.rdd.getNumPartitions())

    # ---------------------------------------
    # Experiment 3: Repartition
    # ---------------------------------------

    repartitioned_orders = orders_df.repartition(6)

    print("\n========== AFTER REPARTITION ==========")

    print(
        "Number of partitions:",
        repartitioned_orders.rdd.getNumPartitions()
    )

    # ---------------------------------------
    # Experiment 4: Inspect records
    # ---------------------------------------

    print("\n========== PARTITION DISTRIBUTION ==========")

    distribution = (
        repartitioned_orders.rdd
        .mapPartitionsWithIndex(
            lambda partition_id, records: [
                (partition_id, list(records))
            ]
        )
        .collect()
    )

    for partition_id, records in distribution:
        print(f"Partition {partition_id}: {records}")

finally:
    spark.stop()
