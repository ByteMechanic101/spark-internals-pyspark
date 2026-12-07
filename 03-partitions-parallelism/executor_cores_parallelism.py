
import os
import sys
import time

os.environ["PYSPARK_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark import TaskContext


def run_experiment(master):

    print(f"\n\n========== MASTER: {master} ==========")

    spark = (
        SparkSession.builder
        .appName(f"SparkParallelism_{master}")
        .master(master)
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    try:

        sc = spark.sparkContext
        sc.setLogLevel("WARN")

        # ---------------------------------------
        # 1. Create input data
        # ---------------------------------------

        orders = list(range(1001, 1081))

        orders_rdd = sc.parallelize(orders, 8)

        print("Master:", sc.master)
        print("Default parallelism:", sc.defaultParallelism)
        print("Number of partitions:", orders_rdd.getNumPartitions())

        # ---------------------------------------
        # 2. Process each partition
        # ---------------------------------------

        def process_partition(partition_id, records):

            context = TaskContext.get()

            records = list(records)

            start = time.time()

            time.sleep(3)

            end = time.time()

            yield {
                "partition_id": partition_id,
                "task_attempt_id": context.taskAttemptId(),
                "record_count": len(records),
                "duration": round(end - start, 2)
            }

        # ---------------------------------------
        # 3. Trigger execution
        # ---------------------------------------

        start_time = time.time()

        results = (
            orders_rdd
            .mapPartitionsWithIndex(process_partition)
            .collect()
        )

        end_time = time.time()

        # ---------------------------------------
        # 4. Display results
        # ---------------------------------------

        print("\nTask results:")

        for result in sorted(results, key=lambda x: x["partition_id"]):
            print(result)

        print("\nTotal elapsed time:", round(end_time - start_time, 2), "seconds")

    finally:
        spark.stop()


# ---------------------------------------
# Execute three configurations
# ---------------------------------------

for master in ["local[2]", "local[4]", "local[*]"]:
    run_experiment(master)
