# Module 01 — Spark Architecture

This module explores the foundational architecture of Apache Spark using PySpark 3.5.8.

The objective is to understand how a Spark application is initialized, how Python communicates with the JVM, how Spark distributes work across partitions, and how SparkSession and SparkContext interact.

Rather than focusing only on API usage, these experiments investigate the execution model behind the APIs.

---

## Environment

| Component | Version |
|---|---|
| Apache Spark | 3.5.8 |
| PySpark | 3.5.8 |
| Python | 3.11 |
| Scala | 2.12.18 |
| Java | 11 |
| Execution Mode | Local |
| Master | `local[4]` |

## Experiments

### Experiment 01 — Spark Application and Partition Execution

**File:** `01_spark_architecture.py`

#### Objective

Understand how a Spark application is initialized and how Spark distributes data into partitions and executes partition-level tasks.

#### Concepts explored

- SparkSession initialization.
- SparkContext creation and application metadata.
- Local execution mode using `local[4]`.
- Default parallelism.
- RDD creation using `parallelize()`.
- Partition inspection using `mapPartitionsWithIndex()`.
- Task metadata using `TaskContext`.
- Python process identification using `os.getpid()`.

#### Execution flow

```text
Python Driver
     |
     v
SparkSession
     |
     v
SparkContext
     |
     v
RDD Creation
     |
     v
4 Data Partitions
     |
     v
4 Partition-Level Tasks
     |
     v
Task Execution
     |
     v
collect()
     |
     v
Results Returned to Driver
```

#### Experiment configuration

```python
spark = (
    SparkSession.builder
    .appName("SparkInternalsLesson01")
    .master("local[4]")
    .getOrCreate()
)

data = list(range(1, 17))
rdd = spark.sparkContext.parallelize(data, 4)
```

#### Observations

The input dataset contains 16 records and is distributed across four partitions.

| Partition | Records |
|---|---|
| 0 | 1, 2, 3, 4 |
| 1 | 5, 6, 7, 8 |
| 2 | 9, 10, 11, 12 |
| 3 | 13, 14, 15, 16 |

Each partition is processed by a task during the action.

The experiment also captures:

- Partition ID
- Stage ID
- Task attempt ID
- Python process ID
- Thread name
- Records processed by the partition

#### Key discoveries

1. A Spark application has a driver responsible for coordinating execution.
2. An RDD can be divided into multiple partitions.
3. Spark schedules tasks to process partitions.
4. `local[4]` allows up to four tasks to execute concurrently in local mode.
5. `TaskContext` provides metadata about the currently executing task.
6. Python worker processes are separate from the JVM Spark driver.

**Important distinction:** A partition is a logical data unit, whereas a Python worker is an operating-system process. They are not permanently associated one-to-one.

---

### Experiment 02 — Understanding SparkSession Internals

**File:** `02_spark_session.py`

#### Objective

Understand the relationship between the Python SparkSession, JVM SparkSession, SparkContext and multiple SQL sessions.

#### Concepts explored

- Python SparkSession and JVM SparkSession.
- Py4J communication between Python and JVM.
- SparkContext and JavaSparkContext.
- `getOrCreate()` behavior.
- Creating independent SQL sessions using `newSession()`.
- SQL configuration isolation.
- Local temporary view isolation.

#### 1. Python and JVM relationship

PySpark provides a Python interface to Spark's JVM-based execution engine.

The experiment inspects the Python objects and their corresponding JVM objects.

```python
print(type(spark))

print(
    spark._jsparkSession.getClass().getName()
)

print(
    sc._jsc.getClass().getName()
)
```

**Observation:**

- Python SparkSession is a Python wrapper.
- JVM SparkSession is the corresponding Spark SQL session.
- `JavaSparkContext` is the Java API wrapper around SparkContext.

Py4J provides the communication bridge between Python and JVM.

#### 2. Understanding `getOrCreate()`

A second SparkSession builder is invoked with a different application name and master configuration.

```python
spark_again = (
    SparkSession.builder
    .appName("AnotherSparkApplication")
    .master("local[2]")
    .getOrCreate()
)
```

**Observation:**

| Check | Result |
|---|---|
| Same Python SparkSession | True |
| Same Python SparkContext | True |
| Same Application ID | True |
| Actual application name | SparkInternalsLesson02 |

The existing SparkSession and SparkContext are reused.

Changing the application name or master in a subsequent builder call does not restart the existing SparkContext.

#### 3. Creating a new SQL session

```python
another_session = spark.newSession()
```

**Observation:**

- A separate SparkSession is created.
- Both sessions share the same SparkContext.
- Both sessions belong to the same Spark application.
- The application ID remains unchanged.

This demonstrates that multiple SQL sessions can exist within one Spark application.

#### 4. SQL configuration isolation

```python
spark.conf.set("spark.sql.shuffle.partitions", "8")

another_session.conf.set(
    "spark.sql.shuffle.partitions", "4"
)
```

**Observation:**

| Session | Shuffle Partitions |
|---|---:|
| Original SparkSession | 8 |
| New SparkSession | 4 |

Runtime SQL configurations are independently maintained between the two sessions.

#### 5. Temporary view isolation

```python
spark.range(5).createOrReplaceTempView("original_view")
```

**Observation:**

| Session | Can access `original_view`? |
|---|---|
| Original SparkSession | Yes |
| New SparkSession | No |

Local temporary views belong to the SparkSession that creates them.

Spark also supports global temporary views, which can be accessed across sessions within the same Spark application.

---

## Combined Architecture Understanding

These experiments establish three important architectural concepts:

| Component | Responsibility |
|---|---|
| Spark Application | Overall running application |
| SparkContext | Connection to Spark's execution environment and application-level coordination |
| SparkSession | Entry point for Spark SQL and DataFrame operations |

Multiple SparkSessions can share a single SparkContext.

```text
             Spark Application
                     |
              SparkContext
                     |
              ---------------
              |             |
         SparkSession A  SparkSession B
              |             |
         SQL Config A   SQL Config B
         Local Views A  Local Views B
```

Both sessions share the underlying Spark application infrastructure while maintaining separate SQL session state.

## Key Takeaways

1. Spark execution is coordinated by the driver.
2. Data is distributed across partitions, which are processed through tasks.
3. PySpark uses Py4J to communicate with the JVM.
4. `getOrCreate()` can reuse an existing SparkSession and SparkContext.
5. `newSession()` creates a separate SQL session without creating a new Spark application.
6. Runtime SQL configurations can be isolated between sessions.
7. Local temporary views are session-specific.
8. Python worker processes and JVM processes have different responsibilities.

## Next Experiments

The next module will investigate Spark job execution:

- Transformations versus actions.
- Lazy evaluation.
- DAG construction.
- Job and stage creation.
- Task scheduling and execution.

The objective is to understand how Spark converts application code into actual distributed work.

---

**Module 01 Status:** Experiments 01 and 02 completed.

**Technology:** Apache Spark 3.5.8 | PySpark | Python 3.11

**Repository:** [ByteMechanic101/spark-internals-pyspark](https://github.com/ByteMechanic101/spark-internals-pyspark)