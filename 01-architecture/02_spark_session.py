
import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable

from pyspark.sql import SparkSession


# --------------------------------------------------
# EXPERIMENT 1: Create SparkSession
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("SparkInternalsLesson02")
    .master("local[4]")
    .getOrCreate()
)

try:

    sc = spark.sparkContext

    print("\n========== EXPERIMENT 1 ==========")

    print("Python SparkSession type:", type(spark))
    print("Python SparkContext type:", type(sc))

    print(
        "JVM SparkSession class:",
        spark._jsparkSession.getClass().getName()
    )

    print(
        "JVM SparkContext class:",
        sc._jsc.getClass().getName()
    )

    print("Application ID:", sc.applicationId)


    # --------------------------------------------------
    # EXPERIMENT 2: Understand getOrCreate()
    # --------------------------------------------------

    print("\n========== EXPERIMENT 2 ==========")

    spark_again = (
        SparkSession.builder
        .appName("AnotherSparkApplication")
        .master("local[2]")
        .getOrCreate()
    )

    print(
        "Same Python SparkSession:",
        spark_again is spark
    )

    print(
        "Same Python SparkContext:",
        spark_again.sparkContext is sc
    )

    print(
        "Same Application ID:",
        spark_again.sparkContext.applicationId == sc.applicationId
    )

    print("Actual application name:", sc.appName)


    # --------------------------------------------------
    # EXPERIMENT 3: Create a New SparkSession
    # --------------------------------------------------

    print("\n========== EXPERIMENT 3 ==========")

    another_session = spark.newSession()

    print(
        "Same SparkContext:",
        another_session.sparkContext is sc
    )

    print(
        "Original application ID:",
        spark.sparkContext.applicationId
    )

    print(
        "New session application ID:",
        another_session.sparkContext.applicationId
    )


    # --------------------------------------------------
    # EXPERIMENT 4: Session Configuration Isolation
    # --------------------------------------------------

    print("\n========== EXPERIMENT 4 ==========")

    spark.conf.set("spark.sql.shuffle.partitions", "8")

    another_session.conf.set(
        "spark.sql.shuffle.partitions", "4"
    )

    print(
        "Original session shuffle partitions:",
        spark.conf.get("spark.sql.shuffle.partitions")
    )

    print(
        "New session shuffle partitions:",
        another_session.conf.get("spark.sql.shuffle.partitions")
    )


    # --------------------------------------------------
    # EXPERIMENT 5: Temporary View Isolation
    # --------------------------------------------------

    print("\n========== EXPERIMENT 5 ==========")

    spark.range(5).createOrReplaceTempView("original_view")

    print(
        "Original session can see view:",
        spark.catalog.tableExists("original_view")
    )

    print(
        "New session can see original view:",
        another_session.catalog.tableExists("original_view")
    )

finally:
    spark.stop()
