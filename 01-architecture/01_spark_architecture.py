
import os
import sys

from pyspark.sql import SparkSession


# --------------------------------------------------
# 1. Python Environment
# --------------------------------------------------

python_executable = sys.executable

os.environ["PYSPARK_PYTHON"] = python_executable

print("Python executable:", python_executable)


# --------------------------------------------------
# 2. Initialize Spark Application
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("SparkInternalsLesson01")
    .master("local[4]")
    .getOrCreate()
)

try:
    sc = spark.sparkContext

    print("Spark Version:", spark.version)
    print("Application ID:", sc.applicationId)
    print("Master:", sc.master)
    print("Default Parallelism:", sc.defaultParallelism)


    # --------------------------------------------------
    # 3. Create an RDD with 4 Partitions
    # --------------------------------------------------

    data = list(range(1, 17))

    rdd = sc.parallelize(data, 4)

    print("Number of Partitions:", rdd.getNumPartitions())


    # --------------------------------------------------
    # 4. Inspect Each Partition During Execution
    # --------------------------------------------------

    def inspect_partition(partition_id, records):

        from pyspark import TaskContext
        import threading

        context = TaskContext.get()

        partition_records = list(records)

        yield {
            "partition_id": partition_id,
            "stage_id": context.stageId(),
            "task_attempt_id": context.taskAttemptId(),
            "process_id": os.getpid(),
            "thread_name": threading.current_thread().name,
            "records": partition_records
        }


    # --------------------------------------------------
    # 5. Trigger Execution
    # --------------------------------------------------

    results = (
        rdd
        .mapPartitionsWithIndex(inspect_partition)
        .collect()
    )


    # --------------------------------------------------
    # 6. Display Execution Information
    # --------------------------------------------------

    for result in results:
        print(result)

finally:
    spark.stop()