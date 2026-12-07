# Chapter 3 — Partitions and Parallelism

## Overview

This chapter explores how Apache Spark divides data into partitions and executes tasks across available processing resources.

The objective is to understand the relationship between partitions, tasks, execution slots, and parallelism through practical PySpark experiments.

**Environment:**
- Apache Spark: 3.5.8
- PySpark: 3.5.8
- Python: 3.11.9
- Execution mode: Local
- Master configurations: `local[2]`, `local[4]`, `local[*]`
- Examples: Retail orders, stores, and sales

---

## Experiments

| No. | Experiment | File |
|---|---|---|
| 1 | Partition Creation | `partition_creation.py` |
| 2 | Partition Distribution | `partition_distribution.py` |
| 3 | Task Scheduling | `task_scheduling.py` |
| 4 | Executor Cores and Parallelism | `executor_cores_parallelism.py` |

---

## 1. Partition Creation

**File:** `partition_creation.py`

### Objective

Understand how Spark creates partitions for RDDs and DataFrames and how repartitioning changes the partition count.

### Concepts explored

- RDD partition creation using `parallelize()`
- DataFrame partition inspection
- `getNumPartitions()`
- Inspecting records within partitions using `mapPartitionsWithIndex()`
- DataFrame repartitioning using `repartition()`

### Key observations

Created an RDD containing 12 records with four partitions.

Each partition contained three records.

The DataFrame created from a local Python collection also had four partitions in this experiment.

After executing:

```python
repartitioned_orders = orders_df.repartition(6)
```

The DataFrame contained six partitions.

The resulting record distribution was:

| Partition | Records |
|---|---:|
| 0 | 3 |
| 1 | 2 |
| 2 | 1 |
| 3 | 1 |
| 4 | 2 |
| 5 | 3 |

**Learning:** Increasing the number of partitions does not guarantee an equal number of records in every partition.

---

## 2. Partition Distribution

**File:** `partition_distribution.py`

### Objective

Understand how Spark distributes records across partitions and how partitioning strategies influence data distribution.

### Concepts explored

- Hash partitioning
- Round-robin partitioning
- Partition-level record counts
- Partitioning by a column
- Uneven partition distribution
- Introduction to data skew

### Experiment A: Hash partitioning

Executed:

```python
store_partitioned_df = orders_df.repartition(4, col("store"))
```

The retail dataset contained 130 orders:

| Store | Records |
|---|---:|
| Store_A | 10 |
| Store_B | 10 |
| Store_C | 10 |
| Store_D | 100 |

Actual distribution:

| Partition | Store | Records |
|---|---|---:|
| 2 | Store_B | 10 |
| 2 | Store_C | 10 |
| 3 | Store_A | 10 |
| 3 | Store_D | 100 |

Partitions 0 and 1 were empty.

### Experiment B: Round-robin partitioning

Executed:

```python
round_robin_df = orders_df.repartition(4)
```

Actual distribution:

| Partition | Records |
|---|---:|
| 0 | 33 |
| 1 | 32 |
| 2 | 32 |
| 3 | 33 |

### Key learnings

- Hash partitioning uses the specified column to determine partition assignment.
- Rows with the same partitioning key are assigned to the same partition.
- Different keys can map to the same partition.
- Hash partitioning does not guarantee balanced partition sizes.
- Round-robin repartitioning distributed the records almost evenly in this experiment.
- Round-robin partitioning does not preserve grouping by store.

**Learning:** Partition count and partition balance are different concepts.

Uneven partition sizes can contribute to data skew and slow execution.

---

## 3. Task Scheduling

**File:** `task_scheduling.py`

### Objective

Understand how Spark creates tasks from partitions and schedules them using available execution capacity.

### Concepts explored

- Relationship between partitions and tasks
- Task attempts
- Task execution intervals
- Local task execution threads
- Default parallelism
- Spark scheduling behavior

### Experiment

Created 80 records and divided them into eight partitions.

Execution configuration:

```python
.master("local[4]")
```

Observed:

| Metric | Result |
|---|---:|
| Total records | 80 |
| Partitions | 8 |
| Default parallelism | 4 |
| Task attempts | 8 |
| Records per partition | 10 |
| Artificial task delay | Approximately 3 seconds |

### Key learnings

- In this simple stage, eight partitions produced eight task attempts.
- Each task processed one partition.
- Four local execution threads provided the potential capacity to run four tasks concurrently.
- Tasks were scheduled as execution capacity became available.
- Task IDs and partition IDs are different concepts.
- Task attempts can be repeated if Spark retries failed tasks.

### PySpark-specific observation

The Python function executed inside a Python worker process.

The thread name reported by:

```python
threading.current_thread().name
```

was `MainThread`.

This is the Python worker's main thread name, not the JVM task execution thread name.

Python thread names should not be used as evidence of Spark task concurrency.

---

## 4. Executor Cores and Parallelism

**File:** `executor_cores_parallelism.py`

### Objective

Understand how available execution capacity influences task scheduling and elapsed time.

### Configurations tested

| Configuration | Meaning |
|---|---|
| `local[2]` | Two local task execution threads |
| `local[4]` | Four local task execution threads |
| `local[*]` | Uses all logical processors available to the JVM |

### Experimental results

Eight partitions were processed, with an artificial three-second delay per partition.

| Configuration | Default Parallelism | Partitions | Elapsed Time |
|---|---:|---:|---:|
| `local[2]` | 2 | 8 | 26.85 sec |
| `local[4]` | 4 | 8 | 17.72 sec |
| `local[*]` | 4 | 8 | Not recorded |

In this environment, `local[*]` reported default parallelism of four.

### Key learnings

- Increasing local execution capacity can reduce execution time.
- The number of partitions remained eight across all configurations.
- `local[*]` used the four logical processors available to the JVM in this environment.
- Execution time includes startup, scheduling, Python worker, and communication overhead.
- Artificial sleep-based timings are not representative of CPU-intensive Spark workloads.

**Important:** Local execution threads should not be confused with distributed cluster executors.

---

## Important Concepts Learned

### Partition

A logical division of data that Spark processes independently.

### Task

A unit of work scheduled by Spark to process a partition within a stage.

### Executor

A Spark process responsible for executing tasks and storing application data.

### Executor Cores

The execution capacity allocated to an executor, influencing how many tasks it can run concurrently.

### Parallelism

The ability to execute multiple tasks at the same time.

### Data Skew

An uneven distribution of data or workload that can cause some tasks to take significantly longer than others.

---

## Important Distinctions

| Concept | Meaning |
|---|---|
| `local[4]` | Four local task execution threads |
| `parallelize(data, 4)` | Creates an RDD with four partitions |
| `repartition(6)` | Redistributes data into six partitions |
| `repartition(4, col("store"))` | Redistributes data using hash partitioning on store |
| `repartition(4)` | Redistributes data without specifying a key |
| `getNumPartitions()` | Returns the number of partitions |

### Production perspective

For a cluster application, nominal task capacity can be estimated as:

```text
Total task slots = Number of executors × Cores per executor
```

For example:

```text
4 executors × 4 cores = 16 nominal task slots
```

Actual task concurrency also depends on available resources, scheduling constraints, and application configuration.

---

## Chapter Completion

Completed all four experiments covering partition creation, partition distribution, task scheduling, and execution capacity.

The experiments established the foundation for understanding how Spark distributes and processes data.

### Next Chapter

**Chapter 4 — Shuffle Internals**

Topics:
- Why shuffle happens
- Shuffle write and shuffle read
- Network data transfer
- Sort-based shuffle
- Disk spill
- Shuffle-related performance considerations