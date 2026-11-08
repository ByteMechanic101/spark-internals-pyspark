# ⚙️ Spark Internals — The Engineer's Deep Dive

**Understanding Apache Spark from the inside out, one experiment at a time.**

This repository documents my hands-on journey into Apache Spark internals, using **PySpark 3.5.8**.
---

## 🎯 Learning Objectives

- Understand Spark architecture and distributed execution.
- Explore how jobs, stages, tasks, and partitions work.
- Understand lazy evaluation and DAG execution.
- Investigate shuffle operations, network transfer, and disk spills.
- Understand Spark memory management and garbage collection.
- Explore Catalyst Optimizer and Tungsten execution.
- Understand PySpark internals, Python workers, Py4J, and serialization.
- Investigate joins, data skew, caching, and Adaptive Query Execution.
- Debug real-world Spark performance and execution problems.

## 🗺️ Learning Roadmap

| #  | Topic                    | Focus                                       |
| -- | ------------------------ | ------------------------------------------- |
| 01 | Spark Architecture       | Driver, Executors, Cluster Manager          |
| 02 | Job Execution            | Transformations, Actions, DAG, Jobs, Stages |
| 03 | Partitions & Parallelism | Task scheduling and data distribution       |
| 04 | Shuffle Internals        | Network transfer, sorting, spilling         |
| 05 | Memory Management        | Execution memory, storage memory, GC        |
| 06 | Catalyst Optimizer       | Logical and physical execution plans        |
| 07 | Tungsten Engine          | UnsafeRow and code generation               |
| 08 | PySpark Internals        | Py4J, Python workers, serialization, Arrow  |
| 09 | Advanced Optimization    | AQE, joins, skew, caching                   |
| 10 | Production Debugging     | OOM, slow stages, executor failures         |

## 🧪 Learning Approach

Every topic is explored through practical experiments:

1. **Understand** — What problem does the Spark component solve?
2. **Visualize** — Understand the internal execution flow.
3. **Experiment** — Write and execute PySpark programs.
4. **Observe** — Inspect Spark UI, execution plans, metrics, and logs.
5. **Investigate** — Understand what happens internally.
6. **Debug** — Reproduce problems and identify their root causes.
7. **Optimize** — Learn how to improve execution and resource utilization.

Source code is used as a reference when it helps explain implementation details. The focus is on understanding, not memorizing classes or methods.

## 🛠️ Technology Stack

- Apache Spark: 3.5.8
- PySpark: 3.5.8
- Python: 3.11
- Scala: 2.12.18 (for implementation reference)
- Java: 11
- IDE: Visual Studio Code

## 📂 Repository Structure

```text
spark-internals-pyspark/
│
├── 01-architecture/
│   ├── README.md
│   └── 01_spark_architecture.py
│
├── 02-job-execution/
├── 03-partitions-parallelism/
├── 04-shuffle-internals/
├── 05-memory-management/
├── 06-catalyst-optimizer/
├── 07-tungsten-engine/
├── 08-pyspark-internals/
├── 09-advanced-optimization/
├── 10-production-debugging/
│
├── notes/
│   ├── concepts.md
│   ├── misconceptions.md
│   └── debugging-journal.md
│
├── requirements.txt
└── README.md
```

## 🚀 Getting Started

Clone the repository:

```bash
git clone https://github.com/ByteMechanic101/spark-internals-pyspark.git
cd spark-internals-pyspark
```

Create a virtual environment:

```bash
python -m venv .venv
```

Activate it on Windows PowerShell:

```powershell
.\.venv\Scripts\Activate.ps1
```

Install dependencies:

```bash
pip install -r requirements.txt
```

## 📈 Progress Tracker

- [ ] Development environment setup
- [ ] First Spark architecture experiment
- [ ] Understand Spark Driver and Executor communication
- [ ] Explore job, stage, and task execution
- [ ] Deep dive into shuffle internals
- [ ] Understand Spark memory management
- [ ] Explore Catalyst and Tungsten
- [ ] Investigate PySpark execution internals
- [ ] Practice production debugging

## 💡 Philosophy

> Don't just make Spark work. Understand why it works, how it works, and what happens when it doesn't.

This is a continuously evolving learning repository. Experiments, observations, mistakes, and discoveries are all part of the journey.

---

**Built with curiosity by ByteMechanic101.** ⚙️