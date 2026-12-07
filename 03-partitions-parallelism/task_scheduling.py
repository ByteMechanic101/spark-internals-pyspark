
from datetime import datetime
import os
import sys
import time
import threading

os.environ["PYSPARK_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark import TaskContext


spark = (
    SparkSession.builder
    .appName("SparkInternalsLesson09")
    .master("local[4]")
    .getOrCreate()
)

try:

    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    # ---------------------------------------
    # 1. Create 8 partitions
    # ---------------------------------------

    orders = list(range(1001, 1081))

    orders_rdd = sc.parallelize(orders, 8)

    print("\n========== INPUT ==========")
    print("Total records:", len(orders))
    print("Number of partitions:", orders_rdd.getNumPartitions())
    print("Available default parallelism:", sc.defaultParallelism)

    # ---------------------------------------
    # 2. Inspect task execution
    # ---------------------------------------

    def inspect_task(partition_id, records):

        context = TaskContext.get()
        records = list(records)

        start_time = time.time()

        print(
            f"START | Partition={partition_id} "
            f"| TaskAttempt={context.taskAttemptId()} "
            f"| Start={datetime.now().strftime('%H:%M:%S.%f')}"
        )

        time.sleep(3)

        end_time = time.time()

        print(
        f"END   | Partition={partition_id} "
        f"| End={datetime.now().strftime('%H:%M:%S.%f')}"
        )

        yield {
            "partition_id": partition_id,
            "task_attempt_id": context.taskAttemptId(),
            "record_count": len(records),
            "duration": round(end_time - start_time, 2)
        }

    # ---------------------------------------
    # 3. Trigger execution
    # ---------------------------------------

    print("\n========== EXECUTION ==========")

    results = (
        orders_rdd
        .mapPartitionsWithIndex(inspect_task)
        .collect()
    )

    # ---------------------------------------
    # 4. Display task information
    # ---------------------------------------

    print("\n========== TASK RESULTS ==========")

    for result in sorted(results, key=lambda x: x["partition_id"]):
        print(result)

finally:
    spark.stop()
