# 4. Spark Partitions, Parallelism, and Partition Management

## 4.1 Partitions & Parallelism Core Concepts

### 4.1.1 Execution Partitions (In-Memory) vs. Storage/Table Partitions (Data Lake/Warehouse)
In distributed computing and Databricks architecture, the term "partition" appears in two distinct contexts that engineers must carefully differentiate:

* **Execution Partitions (In-Memory Spark Partitions):**
  * Logical chunks of a DataFrame held in executor memory or disk during computational execution.
  * Define the unit of physical parallel computation in Apache Spark.
  * Transient and dynamically adjustable during runtime using operations such as `repartition()` or `coalesce()`.
  * Managed entirely by the Spark execution engine and Catalyst optimizer.
* **Storage / Table Partitions (Hive / Delta Lake / File Storage):**
  * Physical directory structures on persistent cloud object storage (e.g., AWS S3, Azure Data Lake Storage Gen2, Google Cloud Storage).
  * Determined by specific table column values (e.g., `/year=2026/month=11/`).
  * Used for partition pruning during query scans to skip irrelevant files on storage.
  * Static until new data is written or a table reorganization/compaction command is executed.

In this module, all discussions focus on **Spark execution partitions**, which dictate how work is divided across worker nodes during runtime processing.

The foundational principle of Spark execution is that a distributed dataset is not processed as a single monolithic block. Instead, data is divided into discrete chunks called partitions. Each partition represents an atomic slice of data that is processed independently and concurrently by an assigned executor core.

The book analogy illustrates this mechanic:
* Processing an entire dataset on a single server is equivalent to one person reading an entire multi-chapter book cover to cover sequentially.
* Splitting the dataset into execution partitions is equivalent to dividing the book by chapters and handing each chapter to a different reader simultaneously.
* Total elapsed processing time decreases proportionally to the number of concurrent readers, assuming no coordination overhead.

Official documentation verification path:
* Refer to official Spark partition concepts in the Databricks documentation: `https://docs.databricks.com/en/tables/partitions.html`
* Refer to DataFrame optimization guides: `https://docs.databricks.com/en/optimizations/index.html`

### 4.1.2 The Partition-Task-Core Execution Relationship (Hardware Parallelism Bounds)
Spark parallelism operates under a strict 1-to-1 mapping rule at the execution layer:

$$\text{1 Task} = \text{Processes 1 Execution Partition} = \text{Executes on 1 CPU Core at a Time}$$

When a stage begins execution across a cluster:
1. The Spark Driver inspects the number of partitions in the target DataFrame.
2. The Driver launches exactly one task per partition for that stage.
3. The Cluster Manager and Driver assign these tasks to available CPU executor cores across worker nodes.
4. An individual CPU core can only process a single task (and therefore a single partition) at any given moment.

```mermaid
flowchart TD
    A[DataFrame: 4 In-Memory Execution Partitions] --> B1[Partition 0]
    A --> B2[Partition 1]
    A --> B3[Partition 2]
    A --> B4[Partition 3]

    B1 --> C1[Task 0]
    B2 --> C2[Task 1]
    B3 --> C3[Task 2]
    B4 --> C4[Task 3]

    C1 --> D1[Worker Node 1: CPU Core 1]
    C2 --> D2[Worker Node 1: CPU Core 2]
    C3 --> D3[Worker Node 2: CPU Core 1]
    C4 --> D4[Worker Node 2: CPU Core 2]
```

Hardware parallelism is strictly bound by the total physical CPU cores available across all active cluster worker nodes:
* If a DataFrame has 10 partitions and the cluster possesses 10 available executor CPU cores, all 10 tasks run concurrently in a single computational wave.
* If a DataFrame has 10 partitions but the cluster possesses only 2 CPU cores, Spark executes the workload in 5 sequential waves of 2 concurrent tasks each.

### 4.1.3 Partition Sizing Trade-offs (Under-Partitioning vs. Over-Partitioning)
Parallelism controls processing speed, while partition count controls how computational workload is split across the cluster. Maximizing cluster efficiency requires balancing two failure modes:

* **Under-Partitioning (Too Few Partitions):**
  * **Core Starvation:** If a cluster has 16 worker cores but the DataFrame only contains 2 partitions, only 2 cores can perform active work. The remaining 14 cores sit completely idle, wasting paid cloud compute capacity.
  * **Memory Exhaustion (Out-of-Memory / OOM Exceptions):** Partitions become too large to fit comfortably in executor memory, forcing executors to spill rows to local disk or causing JVM Out-of-Memory crashes.
  * **Severe Garbage Collection (GC) Pauses:** Massive single objects in the Java heap increase JVM garbage collection overhead.
* **Over-Partitioning (Too Many Partitions):**
  * **Task Scheduling Overhead:** Each partition incurs driver coordination overhead, including task serialization, network RPC scheduling, executor dispatch, and result tracking. When partitions are tiny (e.g., a few kilobytes each), the time spent managing tasks exceeds the actual execution time.
  * **I/O Overhead:** Excessive task counts generate thousands of temporary shuffle files on disk and create fragmented network request queues.
  * **Downstream Storage Fragmentation:** Writing a heavily over-partitioned DataFrame to persistent storage produces thousands of tiny files, leading to the "small file problem" on cloud object storage.

The architectural objective is to establish an optimal balance: sufficient partitions to fully saturate available worker CPU cores without incurring excessive task management and metadata overhead.

## 4.2 Partition Rescaling Mechanics: Repartition vs. Coalesce

### 4.2.1 `repartition(n)`: Full Shuffle Partition Redistribution
The `repartition(numPartitions)` transformation explicitly sets the number of partitions by executing an all-to-all network shuffle across all cluster nodes.

#### 4.2.1.1 Bi-Directional Scaling (Increasing or Decreasing Partition Counts)
Unlike reduction-only methods, `repartition()` can be invoked to scale partition counts in either direction:
* **Increasing Partitions (e.g., 2 -> 5):** Expands execution divisions to exploit newly added cluster compute cores, split oversized data chunks, and increase downstream parallelism for heavy computational workloads.
* **Decreasing Partitions (e.g., 100 -> 10):** Contracts the partition count, but does so by opening an all-to-all network exchange rather than merging adjacent local partitions.

#### 4.2.1.2 Mitigating Data Skew & Uniform Row Distribution Across Executors
A critical feature of `repartition(n)` without a column key is that it applies a round-robin or hash-based redistribution algorithm across all rows.
* If a DataFrame contains 5,000 rows across 2 partitions with severe data skew (e.g., Partition 0 holds 4,800 rows while Partition 1 holds only 200 rows), invoking `.repartition(5)` breaks down the imbalance.
* Spark recalculates partition assignments, resulting in a balanced distribution of approximately 1,000 rows per partition across all 5 target partitions.
* Uniform partition distribution prevents the "straggler task" problem, where a single overloaded CPU core delays the completion of an entire stage while other cores sit idle.

#### 4.2.1.3 Physical Plan Verification: The `Exchange` Operator
Because `repartition()` forces data movement across worker nodes, it introduces a wide transformation boundary.
* Running `df.repartition(n).explain(True)` reveals an explicit `Exchange` operator (e.g., `Exchange RoundRobinPartitioning(5)`) in the physical execution plan.
* The presence of `Exchange` confirms that a network shuffle boundary was injected. All executors must serialize rows, write shuffle files to disk, transmit records across the cluster network, and reconstruct new partitions on receiving nodes.
* This makes `repartition()` computationally expensive in terms of CPU cycles, disk I/O, network bandwidth, and overall cloud operational costs.

```mermaid
flowchart TD
    subgraph Stage1[Stage 1: Source Partitions]
        SP0[Partition 0: Rows 1..3412]
        SP1[Partition 1: Rows 3413..5000]
    end

    subgraph NetworkShuffle[Exchange RoundRobinPartitioning: All-to-All Full Shuffle]
        direction TB
        EX[Network Serialization & Redistribution Layer]
    end

    subgraph Stage2[Stage 2: Repartitioned Target Partitions]
        TP0[Partition 0: ~1000 Rows]
        TP1[Partition 1: ~1000 Rows]
        TP2[Partition 2: ~1000 Rows]
        TP3[Partition 3: ~1000 Rows]
        TP4[Partition 4: ~1000 Rows]
    end

    SP0 --> EX
    SP1 --> EX

    EX --> TP0
    EX --> TP1
    EX --> TP2
    EX --> TP3
    EX --> TP4
```

### 4.2.2 `coalesce(n)`: Local Partition Collapse Without Full Shuffle
The `coalesce(numPartitions)` transformation is specifically designed to downscale the partition count of a DataFrame while avoiding a full network shuffle whenever possible.

#### 4.2.2.1 Partition Merging Mechanics & Network Minimization
Instead of opening an all-to-all shuffle where every node exchanges records with every other node:
* `coalesce(n)` instructs Spark to merge adjacent existing partitions locally on worker nodes.
* If a DataFrame is distributed across 5 partitions and is coalesced down to 2, Spark combines Partition 0, Partition 1, and Partition 2 into Target Partition 0, and Partition 3 and Partition 4 into Target Partition 1.
* Existing data partitions remain on their current nodes, and data is concatenated with minimal cross-node network traffic.
* Rows within an existing partition do not need to be hashed or redistributed, significantly reducing disk serialization, network saturation, and CPU overhead.

The box packaging analogy illustrates this difference:
* `coalesce` is like taking 10 smaller boxes of pre-packed items and placing them into 3 larger shipping crates without unpacking or re-sorting their internal contents.
* `repartition` is like opening all 10 boxes, dumping all contents onto a sorting floor, reorganizing every item, and packing them into new boxes from scratch.

#### 4.2.2.2 Directional Constraint (Downscaling Partition Counts Only)
* `coalesce()` is engineered strictly for **reducing** partition counts (e.g., from 5 down to 2).
* Invoking `df.coalesce(10)` on a DataFrame that currently possesses 2 partitions will **not** increase the partition count to 10. Spark will silently retain the existing 2 partitions, because increasing partition count requires splitting existing data streams, which is mathematically impossible without redistributing rows via a shuffle.
* To increase the number of partitions, `repartition()` must be used.

#### 4.2.2.3 Physical Plan Verification: Absence of Full Shuffle Exchange
* Executing `df.coalesce(n).explain(True)` displays a physical plan that does not contain a full `Exchange RoundRobinPartitioning` operator.
* Spark uses a `CoalesceExec` operator that performs local partition grouping without creating a separate shuffle stage.
* The computational graph avoids stage boundaries, allowing upstream narrow transformations to pipeline directly into the coalesced partition streams.

```mermaid
flowchart TD
    subgraph SourcePartitions[Source Partitions: 5 Partitions]
        P0[Partition 0]
        P1[Partition 1]
        P2[Partition 2]
        P3[Partition 3]
        P4[Partition 4]
    end

    subgraph CoalesceOperation[CoalesceExec: Local Partition Merging - No Full Shuffle]
        direction TB
        M1[Local Concatenation Group A]
        M2[Local Concatenation Group B]
    end

    subgraph CoalescedPartitions[Target Coalesced Partitions: 2 Partitions]
        CP0[Partition 0: Combined P0 + P1 + P2]
        CP1[Partition 1: Combined P3 + P4]
    end

    P0 --> M1
    P1 --> M1
    P2 --> M1
    P3 --> M2
    P4 --> M2

    M1 --> CP0
    M2 --> CP1
```

### 4.2.3 Architectural Comparison & Decision Matrix (Repartition vs. Coalesce)
Understanding the trade-offs between `repartition` and `coalesce` is critical for data engineering pipeline design and Databricks certification:

| Architectural Metric | `repartition(n)` | `coalesce(n)` |
| :--- | :--- | :--- |
| **Primary Purpose** | Increase parallelism; eliminate data skew | Efficiently reduce partition count |
| **Supported Scaling Directions** | Bi-directional (Up and Down) | Downscaling only (Reduction) |
| **Network Shuffle Behavior** | Full Shuffle (`Exchange` across all nodes) | Minimized data movement; no full shuffle |
| **Row Distribution Uniformity** | Evenly balanced (Round-robin or hash-split) | Potential partition size imbalance |
| **Resource Consumption** | High (Heavy CPU, disk spill, network I/O) | Low (Fast, lightweight memory merge) |
| **Primary Production Use Case** | Before complex wide joins or heavy aggregations | Immediately before writing to storage sinks |

Decision Framework:
1. If you need to **increase partition count** to fully saturate available cluster cores: Use `repartition(n)`.
2. If you need to **fix severe data skew** where certain worker tasks take significantly longer than others: Use `repartition(n)` to balance row distribution evenly.
3. If you need to **reduce partition count** after heavy filtering: Use `coalesce(n)`.
4. If you are preparing to **write output files to cloud object storage** (Delta/Parquet/CSV): Use `coalesce(n)` to consolidate file count without paying the performance penalty of a full network shuffle.

## 4.3 Hands-On Partition Inspection & Storage I/O Optimization

### 4.3.1 Inspecting Partitions in Modern Databricks (Serverless / Unity Catalog Compatibility)
In legacy Apache Spark environments, data engineers typically inspected DataFrame partitions using the lower-level Resilient Distributed Dataset (RDD) API:

```python
# Legacy method (Not recommended / often unsupported in modern Databricks compute):
num_partitions = df.rdd.getNumPartitions()
```

#### 4.3.1.1 RDD API Restrictions in Modern Databricks Shared & Serverless Compute
In modern Databricks environments—specifically Databricks Serverless Compute, Shared Access Mode clusters, and Unity Catalog-governed environments:
* Direct access to `df.rdd` is restricted or completely disabled for security isolation, governance enforcement, and automated performance optimization.
* Attempting to call `.rdd` on a DataFrame in restricted environments raises security exceptions or causes driver execution failures.
* Data engineering pipelines must adhere strictly to high-level, supported DataFrame-native operations.

#### 4.3.1.2 DataFrame-Native Inspection via `spark_partition_id()`
To inspect partition distributions without touching the RDD API, Databricks developers use the built-in SQL function `spark_partition_id()` from `pyspark.sql.functions`:

```python
from pyspark.sql.functions import spark_partition_id

# Add a virtual column exposing the partition assignment for each row
partitioned_df = df.withColumn("partition_id", spark_partition_id())
display(partitioned_df)
```

This function assigns a physical partition integer identifier (`0, 1, 2, ...`) to every row, directly revealing how the Spark execution engine distributed records across memory partitions.

To programmatically determine the exact count of active execution partitions:

```python
# Programmatically count distinct active partitions using DataFrame operations
active_partition_count = partitioned_df.select("partition_id").distinct().count()
print(f"Total Active Partitions: {active_partition_count}")
```

### 4.3.2 Measuring Partition Row Distribution & Skew Programmatically
To evaluate whether a dataset suffers from data skew, engineers aggregate row counts per partition ID:

```python
from pyspark.sql.functions import col, count

# Calculate row distribution across physical partitions
partition_stats = (
    df.withColumn("partition_id", spark_partition_id())
    .groupBy("partition_id")
    .agg(count("*").alias("row_count"))
    .orderBy("partition_id")
)

display(partition_stats)
```

Observations from lecture demonstration (5,000-row movie dataset):
* **Default CSV Ingestion (2 Partitions):**
  * Partition 0 contains rows 1 through 3,412.
  * Partition 1 contains rows 3,413 through 5,000.
* **After `df.repartition(5)` (Full Shuffle):**
  * Partition 0: ~1,000 rows
  * Partition 1: ~1,000 rows
  * Partition 2: ~1,000 rows
  * Partition 3: ~1,000 rows
  * Partition 4: ~1,000 rows
  * The dataset is distributed with balanced row counts across all 5 partitions.
* **After `repartitioned_df.coalesce(2)` (Local Merge):**
  * Partition count drops back to 2 partitions (IDs 0 and 1) without incurring an all-to-all shuffle `Exchange`.

### 4.3.3 Mitigating the "Small File Problem" During Storage Sinks
One of the most frequent performance pitfalls in big data engineering is the generation of excessive small files on cloud storage.

#### 4.3.3.1 Partition-to-File Output Mapping (1 Partition = 1 Output File)
When a DataFrame is written to storage (e.g., using `df.write.format("parquet")` or `df.write.csv()`), Spark enforces a 1-to-1 output file generation rule:

$$\text{Number of Output Files on Storage} = \text{Number of Spark In-Memory Execution Partitions}$$

* If a DataFrame has 5 execution partitions when the write action executes, Spark tasks write exactly 5 distinct part files (e.g., `part-00000-...`, `part-00001-...`, `part-00004-...`) inside the target directory.
* If a DataFrame has 200 execution partitions (Spark SQL default shuffle partition count), writing that DataFrame produces 200 individual files on disk, even if the total data volume is only 10 megabytes.

```mermaid
flowchart TD
    subgraph InMemoryPartitions[In-Memory DataFrame Partitions]
        IP0[Partition 0]
        IP1[Partition 1]
        IP2[Partition 2]
        IP3[Partition 3]
        IP4[Partition 4]
    end

    subgraph WriteAction[Storage Sink: df.write]
        W0[Writer Task 0]
        W1[Writer Task 1]
        W2[Writer Task 2]
        W3[Writer Task 3]
        W4[Writer Task 4]
    end

    subgraph PersistentStorage[Cloud Storage Volume: Directory / Output Path]
        F0[part-00000-tid.parquet]
        F1[part-00001-tid.parquet]
        F2[part-00002-tid.parquet]
        F3[part-00003-tid.parquet]
        F4[part-00004-tid.parquet]
    end

    IP0 --> W0 --> F0
    IP1 --> W1 --> F1
    IP2 --> W2 --> F2
    IP3 --> W3 --> F3
    IP4 --> W4 --> F4
```

#### 4.3.3.2 Coalescing Before `write` to Optimize Downstream Read Latency and Cloud Metadata
Writing hundreds or thousands of tiny files introduces the **Small File Problem**:
* **Storage Metadata Bloat:** Cloud storage systems (S3, ADLS, GCS) charge per API request (`LIST`, `GET`). Managing thousands of sub-megabyte files balloons storage directory metadata overhead.
* **Query Degradation:** Downstream reader queries must open, parse footers, and close thousands of separate file connections, destroying read throughput and bypassing columnar vectorized optimizations.
* **Driver Memory Overhead:** The Spark driver must track metadata for every individual file during scan planning.

Production Best Practice:
* Immediately before invoking `.write`, apply `.coalesce(n)` to consolidate data into a target number of files sized appropriately (e.g., target file sizes between 128 MB and 1 GB in production, or 1 to 2 files for small lookup datasets).

```python
# Write pattern avoiding the small file problem:
# Coalesce merges partitions without full shuffle, producing clean target files
(
    transformed_df
    .coalesce(2)
    .write
    .mode("overwrite")
    .csv("/Volumes/workspace/default/thinknicks_volume/movies_output_coalesced")
)
```

### 4.3.4 Cluster Core Alignment Rules of Thumb
Increasing partition count does not automatically accelerate performance. Performance is governed by the physical resources of the compute cluster:

1. **Match Partitions to Available CPU Cores:**
   * Aim for 2 to 4 partitions per available CPU core in the cluster.
   * If a cluster has 8 CPU cores, 16 to 32 execution partitions keep all cores saturated with balanced task waves while providing buffer for straggler task mitigation.
2. **Avoid Core Starvation on Small Workloads:**
   * If total partitions are fewer than available cores (e.g., 2 partitions on an 8-core cluster), 75% of your computing investment sits idle.
3. **Avoid Over-Partitioning on Resource-Constrained Compute:**
   * On single-node or free/community edition clusters with limited cores (e.g., 1 to 2 cores), setting 200 partitions creates severe task scheduling and context-switching overhead without any gain in concurrency.
4. **Target Partition Size Guidelines:**
   * In enterprise production ETL, ideal execution partition sizes in memory should range between 100 MB and 200 MB of uncompressed data per partition.
