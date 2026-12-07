
# Spark Fundamentals

## 1. What is Big Data?

Big Data refers to datasets whose size, speed or complexity makes traditional computing or data-processing approaches insufficient. Big Data is massive, fast-moving, and diverse datasets—often terabytes, petabytes, or more—that are too large, complex, or dynamic for traditional databases and spreadsheets to store and analyze efficiently.

The 3 Vs are:

1. **Volume:** Amount of data generated every second. Traditional systems handle data of smaller terabytes, big data ranges from terabytes to petabytes and beyond.
2. **Velocity:** Speed at which new data arrives and needs to be processed.
3. **Variety:** The different formats and structures data takes. It includes structured data (tables and rows), semi-structured data (logs, JSON, tags), and unstructured data (images, video, audio, free text).

The traditional systems struggle because of the following reasons:

1. **Storage and scaling limits:** Traditional relational databases and spreadsheets often rely on a single server or strict row/capacity limits, and scaling up a single machine is expensive and hits hardware ceilings.
2. **Rigid schemas:** Classic SQL databases expect neat rows and columns defined upfront. Unstructured files like videos, photos, or messy text do not fit cleanly into fixed tables without heavy prep.
3. **Batch-oriented speed:** Traditional workflows typically process data in periodic batches rather than on the fly, slowing down time-sensitive tasks like fraud detection or live recommendations.

Modern big data setups instead use distributed storage and parallel processing—such as cloud object storage, Apache Spark, and MongoDB for flexible document workloads—to spread data and compute across many machines.

## 2. Why Apache Spark?

Apache Spark is an open source, distributed analytics engine, designed for fast and large scale data processing. It processes data in memory (RAM) across multiple clusters of machines which makes it much faster than disk-heavy frameworks like Hadoop MapReduce.

Distributed processing divides massive datasets and heavy computational tasks across a cluster of multiple interconnected computers (nodes) working together as a single system.

- **Data Partitioning:** Large datasets are split into smaller chunks and stored across different machines in the cluster.
- **Parallel Execution:** Instead of one computer processing everything sequentially, every node processes its local chunk of data simultaneously.
- **Fault Tolerance:** If one machine crashes during a job, the system automatically reassigns that node's work to another healthy machine without failing the entire operation.
- **Horizontal Scalability:** When data grows too large for existing hardware, you can add more commodity servers to the cluster rather than buying a single, ultra-expensive supercomputer.

### Advantages of Spark over MapReduce

- **In-Memory Computation:** Spark keeps intermediate data in RAM rather than writing it back to a hard drive after every step, drastically reducing input/output (I/O) bottlenecks.
- **Unified Ecosystem:** Rather than stitching together separate tools for different jobs, Spark provides built-in libraries for SQL queries (Spark SQL), real-time data streams (Structured Streaming), machine learning (MLlib), and graph processing (GraphX).
- **Developer-Friendly APIs:** Engineers can write concise code in Python (PySpark), Scala, Java, R, or SQL, avoiding the verbose boilerplate code required by older frameworks.
- **Lazy Evaluation & Optimization:** Spark builds an execution plan (Directed Acyclic Graph) of all transformations before running anything, allowing its Catalyst Optimizer to streamline operations and skip unnecessary work.

## 3. What is the Driver?

The Apache Spark Driver is the central control process (or "brain") of a Spark application. It runs the user's main() function, initializes the SparkSession, translates high-level code into an executable plan, and coordinates the distribution of tasks across worker nodes (Executors).

### Core Responsibilities of the Driver

- **Hosting the SparkSession:** The Driver creates and maintains the SparkSession (and underlying SparkContext), which acts as the entry point for all Spark functionality and establishes the connection to the cluster.
- **Building the Execution Plan:** When your code defines transformations (such as filter, groupBy, or join), the Driver builds a logical plan and optimizes it into a physical execution plan using a Directed Acyclic Graph (DAG).
- **Splitting Work into Stages and Tasks:** The Driver breaks the DAG into stages (separated by data shuffles) and divides each stage into smaller tasks, where each task corresponds to one partition of data.
- **Resource Negotiation:** The Driver communicates with the Cluster Manager (such as Kubernetes, YARN, or Spark Standalone) to request memory and CPU cores for the application's Executors.
- **Scheduling and Monitoring:** Once Executors are launched, the Driver assigns tasks directly to them, tracks their progress, and handles retries if a task or node fails.

## 4. What are Executors?

These are distributed JVM processes that run on worker nodes across a cluster for the duration of a Spark application. They run tasks in multiple threads, cache data in memory or on disk, and report status back to the driver.

In Spark, parallelism is directly tied to partitions and CPU cores.

- **Partitions (The Data Chunks):** A large dataset (such as a 100 GB Parquet table) is logically divided into smaller, independent chunks called partitions (for example, 800 partitions of 128 MB each).
- **Tasks (The Units of Work):** Spark creates one task per partition for every stage of an execution plan. If a dataset has 800 partitions, Spark generates 800 tasks to process that stage.
- **Slots / CPU Cores (The Parallelism):** An Executor is configured with a specific number of CPU cores (often 4 to 5 cores per Executor). One CPU core can run one task on one partition at a time.
  - For example, if you have 10 Executors with 4 cores each, your cluster has 40 execution slots and can process 40 partitions simultaneously.
  - Once a core finishes a task, it immediately grabs the next pending task from the queue until all 800 partitions are processed.

## 5. What is a Cluster Manager?

These are distributed JVM processes launched on worker nodes for the duration of a Spark application. They run tasks in multiple threads, cache data in memory or on disk, and report status back to the driver.

When we submit a Spark job (via spark-submit or an orchestration tool), resource allocation follows a five-step handshake:

1. **Application Submission:** We submit our job along with resource configurations (such as `--driver-memory`, `--executor-memory`, `--executor-cores`, and `--num-executors`).
2. **Driver Launch:**
   - In Cluster Mode, the Cluster Manager finds a worker node with enough free capacity and launches the Driver inside a container there.
   - In Client Mode, the Driver starts directly on your local gateway machine and reaches out to the Cluster Manager.
3. **Resource Request:** The Driver's SparkContext sends a formal request to the Cluster Manager asking for a specific number of Executors with defined CPU and memory footprints.
4. **Executor Allocation & Registration:** The Cluster Manager reserves containers across worker nodes and launches the Executor JVM processes inside them. Once started, each Executor registers itself directly with the Driver over the network.
5. **Direct Task Execution:** Once Executors are registered, the Cluster Manager steps out of the way for day-to-day task scheduling. The Driver communicates directly with the Executors to assign tasks until the job finishes, at which point the Driver releases the containers back to the Cluster Manager.

## 6. What is SparkSession?

SparkSession is the single, unified entry point for programming Apache Spark with the DataFrame and Dataset APIs. Introduced in Spark 2.0, it runs inside the Driver and merges several older, separate contexts into one clean interface so developers can read data, run SQL queries, configure cluster settings, and manage distributed execution from a single object.

### How SparkSession Acts as a Single Entry Point

- **Unifies Older Contexts:** Before Spark 2.0, developers had to juggle multiple entry points—SparkContext for core RDD operations, SQLContext for DataFrames, HiveContext for Hive tables, and StreamingContext for streaming. SparkSession wraps all of them under one roof.
- **Connects Code to the Cluster:** When you initialize a SparkSession, it automatically creates (or reuses) the underlying SparkContext, which negotiates resources with the Cluster Manager and communicates with Executors.
- **Provides Data Ingestion & SQL APIs:** Through `spark.read` and `spark.sql()`, it gives direct access to structured data sources (Parquet, Delta, CSV, JSON, JDBC databases) and triggers the Catalyst Optimizer to plan queries.
- **Manages Runtime Configuration:** You use `spark.conf` to inspect or dynamically modify Spark settings (such as shuffle partitions or broadcast join thresholds) while your application is running.
- **Maintains Catalog Metadata:** Via `spark.catalog`, it tracks databases, tables, temporary views, and user-defined functions (UDFs) available to your session.

## 7. What are Transformations and Actions?

In Apache Spark, transformations are lazy operations that define a new DataFrame or RDD from an existing one without running any computation, while actions are eager operations that trigger the actual execution of the pipeline and return a result or write data to storage.

Because Spark uses lazy evaluation, chaining multiple transformations simply builds a logical plan (a Directed Acyclic Graph). Spark waits until an action is called so its Catalyst Optimizer can combine steps and minimize data movement before Executors ever touch the data.

### Examples from Real Estate Listings

**Transformations:**

- `filter()`: Filter properties belonging to a particular city, such as Indore.
- `select()`: Select columns such as `listing_id`, `city`, and `sale_price`.
- `withColumn()`: Create a derived column, such as price per square foot.

**Actions:**

- `show()`: Display property listing records.
- `count()`: Count the total number of property listings.
- `collect()`: Retrieve all property records to the driver.
- `write()`: Save processed property listing data to storage.

## 8. What is Lazy Evaluation?

Lazy evaluation means that Apache Spark does not immediately compute transformations when you write or run them in your code. Instead, Spark records each transformation in a logical execution blueprint called a Directed Acyclic Graph (DAG) and waits until an action (such as `.count()`, `.show()`, or `.write()`) is called before executing any work on the cluster.

### Why Spark Delays Execution

- **Predicate Pushdown (Reading Less Data):** If you load a massive dataset and filter it three steps later, Spark pushes that `.filter()` condition all the way back to the initial file scan. For formats like Parquet or Delta, Spark skips entire file blocks that do not match the filter instead of loading everything into RAM first.
- **Column Pruning:** If a table has 100 columns and your final step only selects 3 of them, Spark reads only those 3 columns from disk rather than parsing all 100.
- **Operation Pipelining (Fusing Steps):** Spark combines multiple consecutive narrow transformations (like a filter, followed by a `withColumn`, followed by a `select`) into a single task inside Executor memory. Records stream through all three steps in one pass without creating intermediate datasets.
- **Avoiding Unnecessary Work:** If your code asks for `.first()` or `.limit(10)` after filtering, Spark stops scanning partitions as soon as it finds the first 10 matching rows rather than processing the entire terabyte-scale dataset.
- **Fault Tolerance Without Checkpointing:** Because the DAG preserves the exact recipe (lineage) used to build every partition, if an Executor node crashes mid-job, Spark simply recomputes only the lost partitions from the original source data rather than restarting the whole job.
