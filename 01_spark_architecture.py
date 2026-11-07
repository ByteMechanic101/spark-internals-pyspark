import os
import sys

python_executable = sys.executable

os.environ["PYSPARK_PYTHON"] = python_executable
os.environ["PYSPARK_DRIVER_PYTHON"] = python_executable

print("Python executable:", python_executable)

from pyspark.sql import SparkSession

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("SparkInternalsLesson01")
    .master("local[4]")
    .getOrCreate()
)

sc = spark.sparkContext

print("Spark Version:", spark.version)
print("Application ID:", sc.applicationId)
print("Master:", sc.master)
print("Default Parallelism:", sc.defaultParallelism)

data = list(range(1, 17))

rdd = sc.parallelize(data, 4)

print("Number of Partitions:", rdd.getNumPartitions())

def inspect_partition(partition_id, records):
    from pyspark import TaskContext
    import os
    import threading

    context = TaskContext.get()

    values = list(records)

    yield {
        "partition_id": partition_id,
        "stage_id": context.stageId(),
        "task_attempt_id": context.taskAttemptId(),
        "process_id": os.getpid(),
        "thread_name": threading.current_thread().name,
        "records": values
    }

results = rdd.mapPartitionsWithIndex(
    inspect_partition
).collect()

for result in results:
    print(result)

spark.stop()
