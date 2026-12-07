
import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql.functions import spark_partition_id, col, count


spark = (
    SparkSession.builder
    .appName("SparkInternalsLesson08")
    .master("local[4]")
    .getOrCreate()
)

try:

    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    # ---------------------------------------
    # 1. Create uneven retail data
    # ---------------------------------------

    orders_data = (
        [(i, "Store_A", 1000) for i in range(1, 11)]
        +
        [(i, "Store_B", 2000) for i in range(11, 21)]
        +
        [(i, "Store_C", 3000) for i in range(21, 31)]
        +
        [(i, "Store_D", 4000) for i in range(31, 131)]
    )

    orders_df = spark.createDataFrame(
        orders_data,
        ["order_id", "store", "amount"]
    )

    print("\n========== SOURCE ==========")

    print("Total records:", orders_df.count())
    print("Initial partitions:", orders_df.rdd.getNumPartitions())

    # ---------------------------------------
    # 2. Repartition by store
    # ---------------------------------------

    store_partitioned_df = orders_df.repartition(4, col("store"))

    print("\n========== AFTER REPARTITION ==========")

    print("Partitions:", store_partitioned_df.rdd.getNumPartitions())

    # ---------------------------------------
    # 3. Identify partition for each row
    # ---------------------------------------

    partitioned_orders = store_partitioned_df.withColumn(
        "partition_id",
        spark_partition_id()
    )

    print("\n========== SAMPLE RECORDS ==========")

    partitioned_orders.orderBy("partition_id", "order_id").show(20)

    # ---------------------------------------
    # 4. Count records in each partition
    # ---------------------------------------

    partition_distribution = (
        partitioned_orders
        .groupBy("partition_id")
        .agg(
            count("*").alias("record_count")
        )
        .orderBy("partition_id")
    )

    print("\n========== PARTITION DISTRIBUTION ==========")

    partition_distribution.show()

    # ---------------------------------------
    # 5. Count records by store and partition
    # ---------------------------------------

    store_distribution = (
        partitioned_orders
        .groupBy("partition_id", "store")
        .agg(
            count("*").alias("record_count")
        )
        .orderBy("partition_id", "store")
    )

    print("\n========== STORE DISTRIBUTION ==========")

    store_distribution.show()

    print("\n========== ROUND-ROBIN REPARTITION ==========")

    round_robin_df = orders_df.repartition(4)

    round_robin_distribution = (
        round_robin_df
        .withColumn("partition_id", spark_partition_id())
        .groupBy("partition_id")
        .count()
        .orderBy("partition_id")
    )

    round_robin_distribution.show()

finally:
    spark.stop()
