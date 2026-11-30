# 3. Spark Execution Planning, Lazy Evaluation, and Transformations

## 3.1 Spark Execution Planning & The Catalyst Optimizer

### 3.1.1 Query Planning Fundamentals
In traditional Relational Database Management Systems (RDBMS), an incoming SQL query is declarative: the user defines *what* data is needed, while the DBMS query optimizer determines *how* to execute the query against storage. The optimizer evaluates indexes, table statistics, join orders, and access paths before building a physical execution plan. 

Apache Spark implements an equivalent declarative-to-physical optimization paradigm across distributed datasets. When a developer writes PySpark DataFrame transformations or executes Spark SQL queries, Spark does not execute each line imperatively or sequentially as it is parsed. Instead, Spark analyzes the requested operations, abstracts them into structured relational algebra trees, and systematically optimizes the execution path before executing work across the cluster.

The primary diagnostic interface for observing this planning process is the `explain()` method. Much like the `EXPLAIN` or `EXPLAIN PLAN` command in relational databases (PostgreSQL, Oracle, MySQL, SQL Server), Spark's `explain()` serves as a direct window into the execution engine's internal planning process. It exposes the structural blueprint detailing how data will be scanned from storage, which columns will be projected, where filter predicates will be evaluated, and where costly data redistributions (shuffles) will occur.

Official documentation verification path:
* Refer to query planning and DataFrame optimization at docs.databricks.com under Optimizations and DataFrames documentation sections.

### 3.1.2 The Four Catalyst Planning Phases
Underneath DataFrames and Spark SQL runs the Catalyst Optimizer, Spark's extensible relational optimization engine. When a transformation pipeline is submitted, Catalyst translates high-level code into low-level Java bytecode across four discrete planning phases:

```mermaid
flowchart TD
    A[User Code: PySpark / Spark SQL] --> B[1. Parsed Logical Plan]
    B --> C[2. Analyzed Logical Plan]
    C --> D[3. Optimized Logical Plan]
    D --> E[4. Physical Plan]
    E --> F[Selected Physical Plan / RDD Bytecode Execution]
```

#### 3.1.2.1 Parsed Logical Plan (Unresolved AST)
The moment DataFrame transformations are declared, Spark's parser generates an initial Parsed Logical Plan, structured as an Abstract Syntax Tree (AST). 
* At this initial stage, the plan is classified as unresolved.
* The parser verifies syntax correctness, operator ordering, and transformation structure.
* The parser does not verify whether the referenced relations, table names, or column names actually exist, nor does it know their data types. For example, if a developer writes `df.filter((df.average_rating > 9.0) & (df.numVotes > 1000000))`, the parsed plan registers the intent to filter on attributes named `average_rating` and `numVotes` without checking if those columns exist in the underlying schema.

#### 3.1.2.2 Analyzed Logical Plan (Metadata Resolution)
The unresolved logical plan is passed to the Catalyst Analyzer, which consults the catalog metadata (e.g., Unity Catalog, Hive Metastore, or DataFrame schema definitions):
* Schema Validation & Resolution: The Analyzer resolves relation names, verifies table paths, and binds column string identifiers to concrete schema attributes.
* Type Checking & Coercion: The Analyzer validates whether target attributes support the declared operations (e.g., ensuring `numVotes` is numeric before applying comparison operators like `> 1000000`).
* Error Detection: If a referenced column does not exist or a type mismatch occurs, Catalyst fails fast at this analysis stage, raising an `AnalysisException` before any cluster resources or executor tasks are allocated.
* Once all attributes and relations are bound to metadata, the plan becomes a Resolved (Analyzed) Logical Plan.

#### 3.1.2.3 Optimized Logical Plan (Catalyst Optimization Rules)
Once resolved, the plan enters the Catalyst optimization engine, which executes standard relational optimizations via rule-based optimization (RBO) and cost-based optimization (CBO):
* Predicate Pushdown (Filter Pushdown): Catalyst reorders logical operations so that filter conditions are pushed as close to the storage layer as possible (e.g., evaluating file-level filters during a Parquet/Delta scan rather than filtering in memory after a full table scan).
* Projection Pruning (Column Pruning): Catalyst analyzes downstream operations and discards all unreferenced columns immediately at the file scan level, minimizing disk I/O and memory saturation.
* Expression Simplification & Constant Folding: Static mathematical expressions and Boolean logic are evaluated and simplified at compile time prior to execution.
* Join Reordering & Optimization: Where table statistics are available, Catalyst rearranges multi-table joins or selects optimal join strategies.

#### 3.1.2.4 Physical Plan (Execution Blueprint)
The Optimized Logical Plan defines what logical operations must take place, but not how they will physically execute across a distributed cluster. In the physical planning phase:
* Catalyst generates one or more candidate Physical Plans mapping logical relational operators to concrete physical execution algorithms (e.g., resolving a logical join to a Broadcast Hash Join, Shuffled Hash Join, or Sort-Merge Join).
* A Cost-Based Model selects the candidate physical plan with the lowest computational and network footprint.
* The selected Physical Plan serves as the actual blueprint executed by Spark executors. It details physical file scans (`FileScan csv` or `BatchScan delta`), memory allocations, thread pipelining, and network shuffle stages.
* In the Databricks Runtime (DBR), physical operators may further compile into vectorized C++ execution paths through the Photon engine.

### 3.1.3 Execution Plan Inspection in Databricks
In Databricks notebooks, data engineers inspect execution strategies directly via DataFrame methods:

```python
# Load dataset into a DataFrame
movies_df = spark.read.csv(
    "/Volumes/workspace/default/thinknicks_vol/movies.csv",
    header=True,
    inferSchema=True
)

# Define declarative transformations (Lazy)
high_rated_df = movies_df.filter(
    (movies_df.average_rating > 9.0) & (movies_df.numVotes > 1000000)
)

# Inspect default Physical Plan
high_rated_df.explain()

# Inspect complete Catalyst lineage (Parsed, Analyzed, Optimized, Physical)
high_rated_df.explain(True)
```

Calling `explain()` without arguments prints only the final Physical Plan. 

Passing `explain(True)` produces the full evolutionary trace across all four Catalyst stages:
1. `== Parsed Logical Plan ==` (Unresolved relation tree)
2. `== Analyzed Logical Plan ==` (Resolved attribute schema tree)
3. `== Optimized Logical Plan ==` (Pruned columns and pushed-down filter predicates)
4. `== Physical Plan ==` (Physical operators, file scan parameters, and partitioning)

Crucially, calling `explain()` or `explain(True)` does not execute data processing. It evaluates only the planning pipeline on the driver node, requiring minimal cluster overhead.

### 3.1.4 Data Engineering Implications
Understanding execution plans is essential for real-world enterprise data engineering on Databricks:
* Cost & Compute Optimization: Cloud analytics workloads billed on compute uptime require lean resource utilization. A query executing an unoptimized scan or unnecessary cross-node data transfer directly inflates cloud bills.
* Detecting Inefficient Scans: Inspecting physical plans verifies whether predicate pushdown and column pruning are actually active, preventing full table scans over multi-terabyte data lakes.
* Identifying Accidental Shuffles: Engineers can spot costly `Exchange` operators early in development, identifying opportunities to restructure queries or adjust join strategies before deploying to production.

## 3.2 Execution Semantics: Transformations vs. Actions and Lazy Evaluation

### 3.2.1 The Two-Tier Operation Paradigm
In distributed computing with Apache Spark, writing code is decoupled from executing code. Spark categorizes all DataFrame interactions into a two-tier operational hierarchy:
* Transformations: Declarative instructions that define what data transformations should be applied. They produce a new DataFrame representing the transformed result without modifying the source DataFrame.
* Actions: Imperative commands that instruct Spark to compute a tangible result, return data to the driver node, or persist data to external cloud storage.

The lecture illustrates this paradigm through a culinary analogy:
* Transformations are like writing a recipe: Listing ingredients, specifying chopping instructions, and planning the order of steps does not cook the meal or consume stove heat.
* Actions are like turning on the stove and cooking: The chef begins physical execution only when an order is finalized, preparing the entire recipe efficiently in one sequence.

```mermaid
flowchart TD
    subgraph Planning Phase [Lazy Evaluation / Transformation Graph]
        T1[Read Source Data: spark.read.csv] --> T2[Transformation: filter rating > 9]
        T2 --> T3[Transformation: select title, rating, numVotes]
        T3 --> T4[Transformation: groupBy genre.count]
    end
    
    subgraph Trigger [Action Boundary]
        T4 --> A1{Action Invoked: display / show / write}
    end
    
    subgraph Execution Phase [Cluster Computation]
        A1 --> E1[Catalyst Optimization & Plan Compilation]
        E1 --> E2[Driver schedules Tasks across Executors]
        E2 --> E3[Executors process Partitions in parallel]
        E3 --> E4[Results returned to Driver or written to Storage]
    end
```

### 3.2.2 Operation Taxonomy

#### 3.2.2.1 Core Transformations
Transformations are lazy. When evaluated, they return a new `DataFrame` object with an updated lineage graph (DAG) but do not trigger distributed task execution:
* Row & Column Manipulation:
  * `select(*cols)`: Projects a subset of columns.
  * `filter(condition)` / `where(condition)`: Evaluates boolean filter expressions over rows.
  * `withColumn(colName, col)`: Appends a new column or replaces an existing column.
  * `drop(*cols)`: Removes specified columns from the projection.
* Relational Structuring & Set Operations:
  * `distinct()`: Removes duplicate rows across all or specific projected columns.
  * `union(otherDf)` / `unionByName(otherDf)`: Merges two DataFrames with identical schemas.
  * `join(otherDf, on, how)`: Joins two distributed DataFrames based on join keys.
* Aggregation & Ordering:
  * `groupBy(*cols)`: Groups rows on categorical attributes for downstream aggregation.
  * `agg(*exprs)`: Computes aggregate metrics (e.g., `avg()`, `sum()`, `count()`, `max()`).
  * `orderBy(*cols)` / `sort(*cols)`: Imposes global or partitioned sorting orders.
  * `limit(n)`: Restricts downstream evaluation to the first `n` records.

#### 3.2.2.2 Core Actions
Actions are eager. They trigger the Catalyst optimizer, compile the physical plan into stages and tasks, and execute distributed processing across the cluster:
* Inspection & Rendering:
  * `show(n)`: Formats and outputs the first `n` rows as an ASCII text table in the driver console.
  * `display(df)`: Databricks-native rich UI action rendering interactive, paginated, and chartable tables.
* Data Retrieval to Driver:
  * `collect()`: Pulls every single row from the distributed cluster into driver memory as a list of `Row` objects. (Caution: Can trigger driver Out-Of-Memory / OOM errors on massive datasets).
  * `take(n)` / `head(n)`: Retrieves the first `n` rows to the driver process safely.
  * `first()`: Returns the first row of the DataFrame.
* Aggregation & Computation:
  * `count()`: Evaluates the lineage and returns the total integer row count.
  * `reduce(func)`: Aggregates elements using a binary operator.
* Storage Sinks & Persistence:
  * `write` / `save()`: Materializes DataFrame partitions to cloud storage (Delta Lake, Parquet, CSV, JSON).
  * `saveAsTable(tableName)`: Writes data directly to storage while registering table metadata in Unity Catalog.
  * `foreach(func)` / `foreachPartition(func)`: Applies a custom computational function across all records or partitions.

### 3.2.3 Lazy Evaluation Mechanics & Performance Benefits
Lazy evaluation means Spark postpones physical execution until the latest possible moment—specifically, when an action requires materialization. 

If Spark executed operations eagerly like pandas or standard Python:
* Every intermediate DataFrame would require immediate in-memory materialization or disk caching.
* The system would process entire tables before finding out that a downstream filter only needed 1% of the data.

By deferring computation, lazy evaluation unlocks critical distributed optimization capabilities:

#### 3.2.3.1 Pipeline Fusion and Transformation Chaining
Instead of executing `filter()`, `select()`, and `withColumn()` in separate sequential memory passes, Catalyst fuses compatible operations into a single execution stage. Executors loop over partition records once, applying all row-level expressions simultaneously in CPU cache.

#### 3.2.3.2 I/O Reduction via Predicate and Projection Pushdown
When a read transformation `spark.read.csv(...)` is followed by `filter(average_rating > 9)` and `select("primary_title")`, lazy evaluation allows Catalyst to optimize before hitting disk. Rather than reading the entire multi-gigabyte file into memory, Spark instructs the storage connector to only deserialize the required columns and skip non-matching storage blocks.

#### 3.2.3.3 Pruning Unused Branches and Unmaterialized Work
If an engineer declares several complex transformations during data exploration but never calls an action on them, Spark does not consume any cluster CPU cycles or memory bandwidth on those unmaterialized branches.

Official documentation verification path:
* Refer to lazy evaluation and optimization mechanics at docs.databricks.com under DataFrame transformations and actions documentation.

## 3.3 Dependency Analysis: Narrow vs. Wide Transformations

### 3.3.1 Narrow Dependencies
In Spark, transformations are classified based on how data flows across partitions:
* Definition: A transformation exhibits a Narrow Dependency when each output partition depends on exactly one input partition.
* Data Movement: Zero cross-cluster data movement. All computation happens locally in executor RAM on the partition already resident on that worker node.
* Execution Characteristic: Extremely fast, horizontally scalable, and pipelined.
* Examples:
  * `filter()` / `where()`: Evaluates row predicates within local partitions independently.
  * `select()`: Applies column projections locally.
  * `withColumn()` / `drop()`: Computes new derived fields within the local partition scope.
  * `map()` / `flatMap()`: Row-by-row mapping without cross-partition coordination.

```mermaid
flowchart TD
    subgraph Input Partitions
        IP1[Input Partition 1]
        IP2[Input Partition 2]
        IP3[Input Partition 3]
    end
    
    subgraph Narrow Transformation: filter / select
        OP1[Output Partition 1]
        OP2[Output Partition 2]
        OP3[Output Partition 3]
    end
    
    IP1 -->|1-to-1 Local Processing| OP1
    IP2 -->|1-to-1 Local Processing| OP2
    IP3 -->|1-to-1 Local Processing| OP3
```

### 3.3.2 Wide Dependencies
* Definition: A transformation exhibits a Wide Dependency when each output partition requires data from multiple input partitions.
* Data Movement: Requires data to be reorganized, partitioned by key, and transmitted across the network between cluster executors. This cross-cluster data exchange process is called a Shuffle.
* Execution Characteristic: Resource-intensive, bounded by network bandwidth, disk I/O, and inter-node synchronization.
* Examples:
  * `groupBy()` and aggregations (`sum`, `avg`, `count`): Records sharing identical group keys across all worker nodes must be re-routed to land on the same target partition.
  * `join()` (unless one side is small enough for a broadcast join): Keys from both sides of the join must be co-located onto identical target executors.
  * `distinct()`: Requires comparing rows across all partitions to identify duplicates.
  * `orderBy()` / `sort()`: Imposes global ordering across the entire distributed dataset.
  * `repartition()`: Rebalances data uniformly across a new number of partitions.

```mermaid
flowchart TD
    subgraph Input Partitions
        IP1[Input Partition 1]
        IP2[Input Partition 2]
        IP3[Input Partition 3]
    end
    
    subgraph The Shuffle Layer [Network Redistribution / Exchange]
        S1{Shuffle Write & Exchange}
    end
    
    subgraph Output Partitions
        OP1[Output Partition 1]
        OP2[Output Partition 2]
        OP3[Output Partition 3]
    end
    
    IP1 --> S1
    IP2 --> S1
    IP3 --> S1
    
    S1 -->|Reorganized by Key| OP1
    S1 -->|Reorganized by Key| OP2
    S1 -->|Reorganized by Key| OP3
```

The lecture clarifies this through a classroom analogy:
* Narrow Transformation: Like students in different classrooms completing assignments at their own desks. No coordination or movement between rooms is required.
* Wide Transformation: Like rearranging students from all classrooms into new project groups based on their subjects. Students must pack up, walk through the hallways, and reorganize into different rooms.

### 3.3.3 The Anatomy & Cost of a Shuffle
A shuffle is the most computationally expensive operation in distributed data processing. When a shuffle is triggered:
1. Shuffle Write (Map Side): Each executor takes its local partition records, computes partition buckets based on a hash of the grouping/join key, serializes the data to disk, and writes temporary shuffle files.
2. Network Transfer: Downstream executors fetch their corresponding data blocks over the cluster network from every upstream executor.
3. Shuffle Read & Merge (Reduce Side): Target executors deserialize the incoming network streams, buffer them in memory (or spill excess data to local disk), merge records sharing identical keys, and finalize the transformation.
4. Synchronization Barrier: All upstream tasks in the current stage must finish writing shuffle files before any downstream task can begin reading, creating an execution bottleneck.

Because shuffles heavily consume CPU (serialization/deserialization), local disk I/O, and cluster network bandwidth, minimizing unnecessary shuffles is a central objective of Spark performance tuning.

### 3.3.4 Identifying Shuffle Boundaries in Execution Plans
In Spark's execution engine, shuffles delineate the boundaries between different execution Stages. 

When diagnosing query plans using `df.explain()`, wide transformations appear explicitly as an `Exchange` operator:
* An `Exchange hashpartitioning(...)` indicates that records are being hashed and redistributed across worker nodes based on specific join or grouping keys.
* The presence of `Exchange` confirms that a wide transformation and stage boundary exist.
* Conversely, a physical plan consisting entirely of operations like `FileScan`, `Filter`, and `Project` confirms that the entire pipeline runs as a single stage composed solely of narrow transformations.

Official documentation verification path:
* Refer to wide vs. narrow transformations and stage boundaries at docs.databricks.com under DataFrame transformations and optimizations documentation.
