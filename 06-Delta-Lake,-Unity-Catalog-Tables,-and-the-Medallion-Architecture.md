# 6. Delta Lake, Unity Catalog Tables, and the Medallion Architecture

## 6.1 Delta Lake Foundations

### 6.1.1 Limitations of Plain Data Lake Storage (Parquet Files)

#### 6.1.1.1 Absence of Transaction Support, Version Control, and Atomic Write Guarantees
Traditional cloud data lakes store datasets as collections of raw files—most commonly Apache Parquet, CSV, or JSON—inside distributed object storage such as Amazon S3, Azure Data Lake Storage (ADLS Gen2), or Google Cloud Storage (GCS). While columnar formats like Apache Parquet provide strong analytical read performance and compression, plain object storage lacks the transactional guarantees of a relational database management system (RDBMS):
* **No ACID Transactions:** Object stores provide file-level operations (`PUT`, `GET`, `DELETE`), not multi-file atomic commits. A Spark job writing a large dataset typically emits dozens or hundreds of individual Parquet part-files.
* **No Built-in Version Control:** Overwriting a directory replaces or deletes files in place without retaining historical snapshots, making rollbacks or point-in-time auditing impossible without custom engineering.
* **No Write-Completion Guarantees:** Readers inspecting a directory cannot inherently distinguish between a completed batch of files and an in-progress or failed write.

#### 6.1.1.2 Partial Write Failures, Corrupted Datasets, and Dirty Reads
In production pipelines, the lack of atomicity creates severe operational risks:
* **Partial Write Corruption:** If a distributed Spark job writing millions of records crashes halfway through execution, some Parquet files may already be committed to cloud storage while others are missing. Because there is no automatic rollback, the directory is left in an inconsistent, corrupted state.
* **Dirty and Inconsistent Reads:** If a downstream BI dashboard or analyst query reads the table while a concurrent pipeline is actively overwriting or appending files, the reader may observe incomplete or contradictory results.
* **Loss of Trust:** In business-critical domains (such as retail sales reporting), inconsistent dashboards and conflicting metrics erode stakeholder confidence in the data platform.

### 6.1.2 The Delta Lake Storage Layer Architecture

#### 6.1.2.1 Open-Source Transactional Layer Over Cloud Object Storage
**Delta Lake** is an open-source storage layer built on top of cloud object storage and deeply integrated with Apache Spark and Databricks. Rather than replacing the data lake, Delta Lake adds a structured metadata and transaction management layer directly over open-format files. From a user and SQL perspective, a Delta table behaves like a reliable, managed database table while retaining the low-cost scalability of cloud object storage.

#### 6.1.2.2 Physical Storage Anatomy: Apache Parquet Data Files and `_delta_log`
A Delta Lake table is not a proprietary binary blob; physically, it consists of two co-located components inside the table's storage directory:
1. **Apache Parquet Data Files:** The actual tabular records are stored as standard, columnar Parquet files optimized for analytical compression and vectorized scanning.
2. **The Transaction Log (`_delta_log/`):** A dedicated subdirectory created alongside the Parquet files that maintains an ordered, append-only record of every transaction committed to the table.

```mermaid
flowchart TD
    A["Delta Table Directory (e.g., s3://bucket/bronze/walmart_dataset/)"] --> B["_delta_log/ (Transaction Log)"]
    A --> C["Data Files (Apache Parquet)"]
    B --> B1["00000000000000000000.json (Version 0: Initial Write / Schema)"]
    B --> B2["00000000000000000001.json (Version 1: Set Table Properties)"]
    B --> B3["00000000000000000002.json (Version 2: Add Column / Update)"]
    C --> C1["part-00000-xxx.snappy.parquet"]
    C --> C2["part-00001-yyy.snappy.parquet"]
```

#### 6.1.2.3 Role of `_delta_log` in Tracking Operations and Consistency
Every operation that modifies a Delta table—`INSERT`, `UPDATE`, `DELETE`, `MERGE`, or schema `ALTER`—writes an atomic JSON commit entry into `_delta_log/`:
* **Atomic Visibility:** Readers consult `_delta_log` first to determine exactly which Parquet files belong to the latest committed snapshot. Uncommitted or failed partial files are ignored.
* **History & Auditability:** The sequential log entries preserve complete table lineage and operation metadata (timestamp, operation type, user/job identity).
* **Schema Management:** Table schema and constraints are stored in the log, enabling schema enforcement on write.

Official verification path:
* Refer to official Delta Lake architecture documentation: `https://docs.databricks.com/en/delta/index.html`

## 6.2 ACID Transactions and Time Travel in Delta Lake

### 6.2.1 ACID Properties in Distributed Lakehouse Storage

#### 6.2.1.1 Atomicity, Consistency, Isolation, and Durability
Delta Lake brings relational **ACID** semantics to distributed cloud object storage:
* **Atomicity:** Write operations follow an all-or-nothing contract. Either the entire operation commits cleanly to `_delta_log` and all associated Parquet files become visible together, or the transaction fails and nothing changes in the table's logical state.
* **Consistency:** Table invariants and schema constraints are validated before a commit is finalized, ensuring readers never observe malformed or partially written records.
* **Isolation:** Concurrent readers and writers are isolated via snapshot isolation and optimistic concurrency control. Readers always see a consistent point-in-time snapshot, and multiple writers do not silently corrupt each other's updates.
* **Durability:** Once a transaction is committed to `_delta_log` on cloud object storage (such as S3, ADLS, or GCS), the state is persisted durably.

#### 6.2.1.2 Concurrency Control for Simultaneous Reads and Writes
In enterprise environments, multiple ETL pipelines often write to a table while analysts and BI tools query it simultaneously. Delta Lake handles this concurrency automatically:
* Readers resolve the active snapshot from `_delta_log` at query start and read immutable Parquet files, completely unaffected by concurrent writes in progress.
* Failed jobs leave orphaned temporary files unreferenced by `_delta_log`, preventing table corruption.

### 6.2.2 Delta Lake Versioning and Time Travel

#### 6.2.2.1 Append-Only Versioning Model
Because Parquet data files are immutable in object storage, Delta Lake never overwrites existing data files in place during an `UPDATE`, `DELETE`, or `ALTER`:
* Every write or DDL/DML operation (`INSERT`, `UPDATE`, `DELETE`, `ALTER TABLE`) produces a **new table version** (Version `0`, `1`, `2`, `3`, ...).
* When rows are updated, Delta Lake writes new Parquet files containing the updated rows and records in `_delta_log` which older files are logically removed and which new files are added for the new version.
* Original raw source files (such as an ingested CSV in S3) remain completely untouched.

```mermaid
flowchart TD
    V0["Version 0: CREATE TABLE (Initial Ingestion)"] --> V1["Version 1: SET TBLPROPERTIES"]
    V1 --> V2["Version 2: ALTER TABLE ADD COLUMN temp_category"]
    V2 --> V3["Version 3: UPDATE SET temp_category = CASE WHEN ..."]
    V0 -. "VERSION AS OF 0" .-> Q0["Historical Snapshot Query (No temp_category)"]
    V3 -. "Latest Snapshot (Default)" .-> Q3["Current Table State (Populated temp_category)"]
```

#### 6.2.2.2 Querying Historical Snapshots (`VERSION AS OF` and Timestamp)
**Time travel** allows engineers and analysts to query any prior version of a Delta table using standard SQL or DataFrame options:
* **By Version Number:**
```sql
SELECT *
FROM workspace.default.walmart_dataset VERSION AS OF 0
WHERE holiday_flag = 1;
```
* **By Timestamp:** Conceptualized as *"show me what this table looked like yesterday"* (e.g., `TIMESTAMP AS OF '2026-12-09T00:00:00Z'`).

#### 6.2.2.3 Auditing, Debugging, Recovery, and Reproducibility
Time travel provides critical operational safeguards without complex backup infrastructure:
* **Error Recovery:** If an engineer accidentally deletes records or executes a flawed `UPDATE`, the prior state can be inspected immediately or restored.
* **Auditing & Compliance:** Track exactly how records evolved across pipeline runs.
* **Reproducible Reporting & ML:** Re-run historical reports or machine learning experiments against the exact data snapshot used at a prior point in time.

### 6.2.3 Practical Walkthrough: Schema Evolution, Updates, and History Inspection

#### 6.2.3.1 Adding and Populating Derived Columns
In the lecture demonstration on the `walmart_dataset` Delta table, a business requirement is introduced to classify numeric `temperature` values into `Cold`, `Mild`, and `Hot`:
1. **Schema Modification (Creates a new version):**
```sql
ALTER TABLE workspace.default.walmart_dataset
ADD COLUMN temp_category STRING;
```
   At this stage, the new column exists in the table schema with `NULL` values across existing rows.
2. **Conditional Row Update (Creates the next version):**
```sql
UPDATE workspace.default.walmart_dataset
SET temp_category = CASE
  WHEN temperature < 40 THEN 'Cold'
  WHEN temperature BETWEEN 40 AND 70 THEN 'Mild'
  ELSE 'Hot'
END;
```

#### 6.2.3.2 Inspecting Table History and Verifying Source Immutability
Inspecting the table's **History** tab in Catalog Explorer (or running `DESCRIBE HISTORY`) reveals every committed version sequentially:
* `Version 0`: Table creation (`CREATE TABLE`)
* `Version 1`: Set table properties (`SET TBLPROPERTIES`)
* `Version 2`: Add column (`ADD COLUMNS`)
* `Version 3`: Conditional update (`UPDATE`)

Querying `VERSION AS OF 0` returns the original schema without `temp_category`, whereas querying `VERSION AS OF 3` (or the default latest table) returns the populated `Cold`/`Mild`/`Hot` classifications—while the original raw CSV file in S3 remains completely unaltered.

Official verification path:
* Refer to official Delta Lake history and time travel docs: `https://docs.databricks.com/en/delta/history.html`

## 6.3 Managed vs. External Tables in Unity Catalog

### 6.3.1 Data Ownership and Lifecycle Control
In Databricks and Unity Catalog, every table is classified as either a **Managed Table** or an **External Table**. This distinction governs who controls the physical storage location and what happens to the underlying data files when a table is dropped.

```mermaid
flowchart TD
    T["Unity Catalog Table"] --> M["Managed Table"]
    T --> E["External Table"]
    M --> M1["Metadata: Managed by Databricks"]
    M --> M2["Storage Location: Databricks-Managed Default Storage"]
    M --> M3["DROP TABLE: Deletes Metadata AND Underlying Data Files"]
    E --> E1["Metadata: Managed by Databricks"]
    E --> E2["Storage Location: User-Specified Cloud Path (S3 / ADLS / GCS)"]
    E --> E3["DROP TABLE: Deletes Metadata ONLY; Data Files Remain Intact"]
```

### 6.3.2 Managed Tables

#### 6.3.2.1 Databricks-Controlled Metadata and Storage
When you create a **Managed Table** (without specifying an external `LOCATION`), Databricks manages the entire lifecycle:
* Databricks automatically determines where the underlying Parquet/Delta files are stored within its managed storage location.
* Users interact exclusively with the logical table name (e.g., `workspace.default.movies_dataset`) without managing cloud bucket paths.

#### 6.3.2.2 `DROP TABLE` Behavior
If a managed table is dropped (`DROP TABLE ...`), **both the catalog metadata and the underlying data files are deleted** from storage. Conceptually, Databricks owns both the table definition and the physical data.

#### 6.3.2.3 Recommended Use Cases
Managed tables minimize operational overhead and are well suited for:
* Learning and exploratory analysis.
* Rapid prototyping and temporary intermediate datasets.
* Workloads where Databricks is the sole system managing the storage lifecycle.

### 6.3.3 External Tables

#### 6.3.3.1 User-Controlled Cloud Storage with Databricks-Managed Metadata
When creating an **External Table**, you explicitly specify a cloud storage `LOCATION` (such as an Amazon S3 bucket, Azure ADLS container, or Google Cloud Storage path):
* Databricks manages only the **table metadata** (schema, column types, catalog registration, and permissions).
* The actual Parquet/Delta files remain in the external cloud storage path under your organization's direct control.

#### 6.3.3.2 `DROP TABLE` Behavior
If an external table is dropped, **only the table reference (metadata) inside Unity Catalog is removed**. The underlying data files in S3/ADLS/GCS remain completely untouched and can be re-registered or read by other tools. Conceptually, Databricks reads and governs access to the data, while you own and manage the physical storage.

#### 6.3.3.3 Recommended Use Cases
External tables are widely preferred for:
* **Production Workloads:** Preventing catastrophic data loss from an accidental `DROP TABLE` statement.
* **Shared Datasets:** Allowing multiple platforms or external engines to access the same cloud storage files.
* **Compliance & Security Policies:** Enforcing strict corporate cloud storage retention, encryption, or bucket-level governance policies.

| Characteristic | Managed Table | External Table |
| :--- | :--- | :--- |
| **Metadata Management** | Databricks (Unity Catalog) | Databricks (Unity Catalog) |
| **Storage Location** | Databricks-managed location | User-specified path (`S3`, `ADLS`, `GCS`) |
| **Creation Requirement** | No `LOCATION` clause | Explicit `LOCATION` clause (via External Location) |
| **`DROP TABLE` Impact** | Deletes metadata **and** data files | Deletes metadata **only**; data files remain |
| **Primary Use Case** | Experimentation, dev, temporary tables | Production pipelines, shared data, compliance |

Official verification path:
* Refer to official Unity Catalog table types: `https://docs.databricks.com/en/tables/managed.html` and `https://docs.databricks.com/en/tables/external.html`

## 6.4 End-to-End External Data Integration with Amazon S3 and Unity Catalog

### 6.4.1 Cloud Storage Provisioning (Amazon S3)

#### 6.4.1.1 Globally Unique Bucket Naming and Raw Dataset Ingestion
To integrate external cloud storage with Databricks:
1. Create a general-purpose bucket in **Amazon S3** (Simple Storage Service). Because S3 bucket names share a global namespace across all AWS accounts, the bucket name must be globally unique (e.g., `databricks-demo-thinknicks`).
2. Upload raw source files (such as the Kaggle Walmart Sales CSV dataset containing 6,435 rows) into the bucket. At this stage, the S3 bucket acts as the raw data lake storage layer.

### 6.4.2 Secure Connectivity via Unity Catalog External Locations

#### 6.4.2.1 External Location Prerequisites
To allow Databricks to read from and write to an external S3 bucket securely without embedding static cloud keys in notebooks, Unity Catalog uses an **External Location** object, which pairs two components:
1. **Storage Path:** The target S3 bucket URI (e.g., `s3://databricks-demo-thinknicks/`).
2. **Storage Credential / IAM Role:** An AWS IAM role granting Databricks scoped read/write permissions to that S3 path.

#### 6.4.2.2 Automated Setup via AWS CloudFormation Quick Start
In the course walkthrough, connectivity is provisioned via Databricks Catalog Explorer:
1. Navigate to **Catalog** $\rightarrow$ **Connect** $\rightarrow$ **External Locations** $\rightarrow$ **Create External Location**.
2. Choose the **Quick Start** setup, enter the S3 bucket path, and generate a Databricks Personal Access Token (PAT) for setup authentication.
3. Launch the **AWS CloudFormation** Quick Start template, paste the token, acknowledge IAM resource creation, and create the stack. CloudFormation automatically provisions the IAM role and trust relationship, registering the S3 bucket as an authorized External Location in Databricks.

```mermaid
flowchart TD
    A["1. Provision Amazon S3 Bucket & Upload Raw CSV"] --> B["2. Databricks: Create External Location (Quick Start)"]
    B --> C["3. Generate Token & Launch AWS CloudFormation Stack"]
    C --> D["4. CloudFormation Creates IAM Role & Grants S3 Access"]
    D --> E["5. External Location Active in Unity Catalog"]
    E --> F["6. Query Raw CSV or Materialize External Delta Table"]
```

### 6.4.3 Querying Raw Files and Materializing External Delta Tables

#### 6.4.3.1 Direct SQL Reads Over Raw S3 CSV Files
Once the External Location is registered, a Databricks SQL Warehouse or compute cluster can query the raw CSV directly from S3 in the SQL Editor by specifying the `csv` format, S3 URI, and `header` option. While useful for initial inspection, querying raw CSVs repeatedly lacks columnar compression, statistics, and ACID guarantees.

```sql
select * from csv.`s3://<S3 bucket name>/`
with (header=true)
```


#### 6.4.3.2 Converting Raw CSV to an External Delta Table with Audit Metadata
To establish a reliable Bronze-layer table, the raw CSV is materialized as an **external Delta table** inside `workspace.default.walmart_dataset` pointing to a designated S3 `LOCATION`. Following data engineering best practices, three ingestion audit metadata columns are appended alongside the business columns (`store`, `date`, `weekly_sales`, `holiday_flag`, `temperature`, `fuel_price`, `cpi`, `unemployment`):
* `created_at`: Ingestion timestamp recording when the record entered the lakehouse.
* `source_path`: Original source file path for lineage tracking.
* `record_id`: Unique identifier per ingested record.

```sql
CREATE TABLE workspace.default.walmark_dataset
USING DELTA
LOCATION 's3://<s3 bucket name>/bronze'
AS
select *,
       current_timestamp() as create_at,
       input_file_name() as source_path,
       uuid() as record_id 
from csv.`s3://<s3 bucket name>/`
with (header=true,inferSchema=true);
```


Inspecting the target S3 directory afterward confirms that Databricks automatically wrote **Apache Parquet** data files alongside the **`_delta_log/`** directory inside the specified external path.

#### 6.4.3.3 Verifying Governance Metadata in Catalog Explorer
Opening the table in **Catalog Explorer** (`workspace` $\rightarrow$ `default` $\rightarrow$ `walmart_dataset`) exposes Unity Catalog's unified governance features:
* **Overview & AI Description:** Automated or manual table documentation.
* **Schema & Sample Data:** Column types and live row previews.
* **Permissions & Lineage:** Fine-grained access control and upstream/downstream data lineage.
* **History, Metadata & Data Quality:** Full Delta transaction history and table type verification (confirming `walmart_dataset` is an **External** table, whereas earlier uploaded workspace tables like `movies_dataset` are **Managed** tables).

Official verification path:
* Refer to official External Locations documentation: `https://docs.databricks.com/en/connect/unity-catalog/external-locations.html`

## 6.5 The Medallion Architecture (Bronze, Silver, Gold)

### 6.5.1 Staged Data Refinement Paradigm

#### 6.5.1.1 Purpose of Progressive Quality, Governance, and Usability Improvements
The **Medallion Architecture** is a multi-hop data design pattern used in lakehouse platforms to organize and refine data incrementally. Rather than attempting to ingest, clean, deduplicate, and aggregate raw data in a single monolithic script, data flows through three distinct logical layers—**Bronze**, **Silver**, and **Gold**—with each layer increasing data quality, structure, and business readiness.

#### 6.5.1.2 Why Delta Lake Underpins All Three Medallion Layers
Implementing all three Medallion layers as **Delta tables** on Databricks provides consistent engineering advantages across the entire pipeline:
* **ACID Transactions:** Each layer updates atomically without exposing partial transformations to downstream consumers.
* **Time Travel:** Engineers can debug transformations, audit historical states, and reprocess downstream layers from an exact Bronze or Silver snapshot.
* **Unified Storage:** Data moves from raw to curated within the same lakehouse platform without copying data across separate storage systems.

```mermaid
flowchart TD
    S["Source Systems (S3 CSVs, OLTP DBs, APIs, Logs)"] --> B["Bronze Layer: Raw Ingestion (walmart_dataset)"]
    B --> |"Filter Invalid Rows, Standardize Dates, Derive Columns, Round Metrics"| SI["Silver Layer: Cleaned & Conformed (silver_walmart_sales)"]
    SI --> |"Aggregate KPIs, Group By Dimensions, Business Metrics"| G["Gold Layer: Curated Business Tables"]
    G --> G1["gold_sales_by_store"]
    G --> G2["gold_holiday_impact"]
    G --> G3["gold_monthly_sales"]
    G1 --> BI["BI Dashboards & Built-in Visualizations"]
    G2 --> BI
    G3 --> BI
```

### 6.5.2 Layer Responsibilities and Transformations

#### 6.5.2.1 Bronze Layer (Raw Ingestion)
* **Purpose:** Capture all incoming batch or streaming data from source systems (OLTP databases, APIs, application logs, S3 files) quickly and reliably without losing information.
* **Characteristics:** Minimal or no transformation; data may contain duplicates, missing values, or inconsistent formatting.
* **Role:** Serves as the immutable historical **source of truth** for raw ingested data.

#### 6.5.2.2 Silver Layer (Cleaned and Conformed)
* **Purpose:** Improve data quality, structure, and reliability for downstream engineering and analytical exploration.
* **Typical Transformations:** Removing invalid or corrupt records, deduplication, handling `NULL` values, standardizing date/numeric formats, and adding derived structural columns.
* **Role:** Provides a clean, conformed, and trustworthy enterprise dataset.

#### 6.5.2.3 Gold Layer (Business-Ready and Curated)
* **Purpose:** Deliver aggregated, domain-specific datasets optimized for business intelligence (BI), reporting, and executive decision-making.
* **Typical Transformations:** Business-level aggregations, KPI calculations, and dimensional modeling (Star or Snowflake schemas).
* **Role:** Powers low-latency dashboards, SQL analytics, and strategic business insights.

### 6.5.3 End-to-End Medallion Walkthrough (Walmart Sales Pipeline)

#### 6.5.3.1 Bronze Layer: Raw S3 CSV Ingestion
In the course project (`Project 1 - Medallion Project`), the Bronze notebook ingests the raw Walmart CSV from Amazon S3 into `workspace.default.walmart_dataset` as an external Delta table, preserving all raw columns (`store`, `date`, `weekly_sales`, `temperature`, `fuel_price`, `cpi`, `unemployment`, `holiday_flag`) alongside ingestion metadata without altering business values. (see SQL in 6.4.3.2)


#### 6.5.3.2 Silver Layer: Data Cleaning and Standardization
The Silver notebook transforms `walmart_dataset` into a refined Delta table named `silver_walmart_sales` using Spark SQL:
* **Data Quality Filtering:** Filters out invalid records where `weekly_sales IS NULL` or `weekly_sales <= 0`.
* **Format Standardization:** Parses and standardizes the `date` column into a proper date type.
* **Derived Columns:** Extracts `year` and `month` columns from the standardized date to simplify time-series queries.
* **Numeric Precision:** Rounds noisy floating-point columns (`cpi`, `temperature`, `unemployment`) for analytical consistency.

```sql
Create or Replace Table silver_walmart_sales
using delta
as
select 
    Store,
    to_date(date,'yyyy-MM-dd') as Date,
    Weekly_Sales,
    Holiday_Flag,
    Temperature,
    Fuel_Price,
    CPI,
    Unemployment,
    Year(to_date(date,'yyyy-MM-dd')) as Year,
    Month(to_date(date,'yyyy-MM-dd')) as Month
from workspace.default.walmark_dataset
where Weekly_Sales is not null
and Weekly_Sales >0;

UPDATE silver_walmart_sales
set
    Weekly_Sales=round(Weekly_Sales,2),
    Temperature=round(Temperature,2),
    Fuel_Price=round(Fuel_Price,2),
    CPI=round(CPI,2),
    Unemployment=round(Unemployment,2);
```



#### 6.5.3.3 Gold Layer: Business Aggregations and Visualizations
The Gold notebook queries `silver_walmart_sales` to build three analytics-ready Delta tables:
1. **`gold_sales_by_store`:** Sums `weekly_sales` grouped by `store` (ordered descending) to identify top-performing retail locations.
2. **`gold_holiday_impact`:** Calculates total and average `weekly_sales` grouped by `holiday_flag` (`1` = holiday week, `0` = non-holiday week) to quantify seasonal holiday lift.
3. **`gold_monthly_sales`:** Sums `weekly_sales` grouped by `year` and `month` (ordered chronologically) to track longitudinal revenue trends.

```sql
Create or replace table gold_sales_by_store
using delta
as select
    Store,
    round(Sum(weekly_sales),2) as Total_Sales
    from workspace.default.silver_walmart_sales
    group by Store;

Create or replace table gold_holiday_impact
using delta
as select
    Holiday_Flag,
    round(Sum(weekly_sales),2) as Total_Sales,
    round(AVG(weekly_sales),2) as Avg_Weekly_Sales
    from workspace.default.silver_walmart_sales
    group by Holiday_flag;

Create or replace table gold_monthly_sales
using delta
as select
    Year,
    Month,
    round(Sum(weekly_sales),2) as Monthly_Sales
    from workspace.default.silver_walmart_sales
    group by year,month
    order by year,month;

```

Using Databricks' built-in notebook **Visualization** editor on `gold_monthly_sales` (configured as a line chart with `month` on the x-axis, monthly sales on the y-axis, grouped by `year`, and y-axis zero-baseline disabled for clearer variance visibility), the pipeline reveals consistent seasonal peaks in **December** and lower sales in **January**—translating raw S3 CSV files into actionable inventory and promotional insights.

Official verification path:
* Refer to official Medallion Architecture documentation: `https://docs.databricks.com/en/lakehouse/medallion.html`
