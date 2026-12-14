# 7 Unity Catalog Governance, Declarative ETL Pipelines, and AI/BI Insights

## 7.1 Data Governance and Unity Catalog Architecture

### 7.1.1 The Need for Centralized Data Governance

#### 7.1.1.1 Preventing Unauthorized Access, Accidental Overwrites, and Regulatory Exposure
In small, single-user prototypes, data access control is rarely a primary concern. In enterprise environments, however, a data platform hosts hundreds or thousands of tables accessed concurrently by distinct teams, automated jobs, and external BI tools, alongside sensitive customer records and strict regulatory requirements. Without centralized governance:
* **Unintended Mutations:** A junior analyst or misconfigured script could accidentally overwrite or drop a production Gold table.
* **Data Exposure:** Sensitive personally identifiable information (PII) or financial metrics could be queried by unauthorized users.
* **Data Swamp Regression:** Lack of ownership, lineage, and policy enforcement erodes organizational trust in the lakehouse.

**Data governance** is the framework of rules, policies, and access controls that ensures data remains secure, organized, auditable, and responsibly used—serving as the boundary between a chaotic data swamp and an enterprise-grade lakehouse.

#### 7.1.1.2 Aligning Governance Across Medallion Layers
In a multi-hop Medallion architecture, different personas require least-privilege access scoped to specific refinement layers:
* **Bronze Layer:** Accessed primarily by **Data Engineers** and automated ingestion pipelines; data scientists and analysts are typically restricted from modifying raw source-of-truth tables.
* **Silver Layer:** Accessed by **Data Engineers** and **Data Scientists** for feature engineering, cleaning, and exploratory modeling.
* **Gold Layer:** Consumed by **Business Analysts**, BI dashboards, and executive reporting tools on a read-only basis.

### 7.1.2 Unity Catalog as the Centralized Governance Layer

#### 7.1.2.1 Unified Access Control, Lineage, and Cross-Workspace Security
**Unity Catalog** is Databricks' centralized governance and security layer across workspaces. Instead of managing fragmented permissions per cluster or per workspace, Unity Catalog provides a single control plane for:
* **Fine-Grained Access Control:** Role-based access control (RBAC) over catalogs, schemas, tables, views, and volumes.
* **Data Lineage & Auditing:** Automated tracking of where data originates and how it flows downstream across notebooks, pipelines, and dashboards.
* **Cross-Workspace Governance:** Consistent security policies applied uniformly across all workspaces attached to the Unity Catalog metastore.

### 7.1.3 The Three-Level Namespace Hierarchy

Unity Catalog organizes all data and AI assets using a standard three-level namespace (`<catalog>.<schema>.<table>`), analogous to RDBMS catalog-schema-table conventions:

```mermaid
flowchart TD
    UC["Unity Catalog Metastore (Centralized Governance & Security)"] --> C1["Catalog: workspace (or finance, marketing)"]
    UC --> C2["Catalog: system / samples"]
    C1 --> S1["Schema: default (Project / Dataset Group)"]
    C1 --> S2["Schema: retail_analytics"]
    S1 --> T1["Table: walmart_dataset (External Delta Table)"]
    S1 --> T2["Table: silver_walmart_sales (Managed Delta Table)"]
    S1 --> V1["Volume: thinknicks_vol (Unstructured / Raw Files)"]
```

#### 7.1.3.1 `Catalog` (Top-Level Container)
The **Catalog** is the top-level organizational boundary—typically representing a business unit, department (e.g., `finance`, `marketing`), or environment (`dev`, `prod`, or the default `workspace` catalog).

#### 7.1.3.2 `Schema` (Database / Dataset Group)
A **Schema** (historically called a database in Hive/Spark) acts as a logical container inside a catalog, grouping related tables, views, and volumes for a specific project or domain (e.g., `default`).

#### 7.1.3.3 `Table`, `View`, and `Volume` (Leaf Data Assets)
The third level contains the concrete data objects queried or accessed by users:
* **Tables:** Structured tabular datasets (Managed or External Delta tables) containing rows and columns.
* **Volumes:** Governed logical references to non-tabular files in cloud object storage.

#### 7.1.3.4 Namespace Isolation and Collision Prevention
Because objects are qualified by `<catalog>.<schema>.<table>` (e.g., `workspace.default.walmart_dataset`), multiple teams can independently maintain tables with identical names (such as `sales`) inside their respective catalogs or schemas without naming collisions.

Official verification path:
* Refer to official Unity Catalog documentation: `https://docs.databricks.com/en/data-governance/unity-catalog/index.html`

## 7.2 Workspace Identity and Access Control in Practice

### 7.2.1 Identity Entities in Databricks Settings

Within Databricks **Settings** → **Identity and Access**, administrators manage three distinct identity types:

#### 7.2.1.1 Users
Individual human identities authenticated via email address (e.g., a workspace administrator account vs. a regular developer or analyst account).

#### 7.2.1.2 Groups
Logical collections of users designed for scalable RBAC. Rather than granting table or workspace permissions to individuals one by one, administrators assign privileges to groups (e.g., a `data_engineers` group for raw/Silver pipelines and an `analytics_team` group for Gold datasets).

#### 7.2.1.3 Service Principals
Non-human machine identities used by automated jobs, CI/CD pipelines, and external applications so production workloads do not depend on an individual employee's credentials.

### 7.2.2 Entitlements and Workspace Onboarding

#### 7.2.2.1 Managing Workspace and Databricks SQL Entitlements
When adding a user (Settings → **Identity and Access** → **Users** → **Add user**), administrators review group memberships (such as the default `users` group) and workspace **entitlements**, including:
* **Workspace Access:** Permits logging into the Databricks workspace UI, creating notebooks, and running interactive compute.
* **Databricks SQL Access:** Permits using the SQL Editor, SQL Warehouses, and BI Dashboards.

#### 7.2.2.2 User Invitation Workflow and Home Directory Isolation
After an administrator adds a user by email, the user receives an invitation email (`Join now`) to authenticate and enter the workspace. By default, a newly onboarded regular user sees an empty workspace scoped to their own isolated home directory (`/Workspace/Users/<user_email>/`), where they can create and execute personal notebooks (e.g., `Test Notebook`).

### 7.2.3 Role-Based Access Control (RBAC) and Admin Governance

#### 7.2.3.1 Workspace Administrator Visibility
A Workspace Administrator retains oversight across the workspace directory tree (`/Workspace/Users/<user_email>/`), allowing admins to inspect user notebooks, audit activity, and enforce compliance policies. Noticeably, the Settings panel itself renders fewer administrative options for a regular user than for a Workspace Administrator.

#### 7.2.3.2 Privilege Boundaries in Catalog Explorer
When a standard, non-admin user opens **Catalog**, they can view default accessible catalogs (`workspace`, `system`, `information_schema`), but the option to **Create Catalog** is restricted—demonstrating least-privilege RBAC enforcement where top-level governance objects are reserved for privileged administrators.

#### 7.2.3.3 Revoking Access and Clean Offboarding
Administrators can revoke workspace access immediately via **Identity and Access** → **Users** → three-dot menu → **Remove**. Once removed, the user loses access to the workspace and its resources upon their next login attempt.

Official verification path:
* Refer to official identity and access management documentation: `https://docs.databricks.com/en/admin/users-groups/index.html`

## 7.3 Data Processing Flows: ETL vs. ELT

### 7.3.1 The Three-Stage Data Lifecycle

Data engineering pipelines transform raw, fragmented operational records into reliable analytical assets through three core stages:

#### 7.3.1.1 Extract
Data originates in external operational systems—OLTP databases, REST APIs, application logs, CSV/JSON files in cloud object storage, or real-time streams. The Extract stage reads this raw data into Databricks without assuming clean formatting.

#### 7.3.1.2 Transform
The Transform stage applies Spark SQL or PySpark logic to cleanse, deduplicate, handle `NULL` values, standardize types/currencies, and enforce business rules.

#### 7.3.1.3 Load
The Load stage persists refined datasets into governed Delta tables (the Gold layer), making them queryable by BI dashboards, SQL analysts, and ML models.

### 7.3.2 Mapping ETL to the Medallion Architecture

The lifecycle stages map directly onto the Medallion layers:
1. **Bronze (Extract / Raw Load):** Ingest raw daily sales CSVs from cloud object storage into a Bronze Delta table as-is.
2. **Silver (Transform):** Deduplicate orders, repair missing keys, standardize date formats, and write to a Silver Delta table.
3. **Gold (Aggregate / Serve):** Compute business KPIs (such as daily revenue) and load them into a Gold Delta table for executive dashboards.

### 7.3.3 Paradigm Shift: Traditional ETL vs. Modern Lakehouse ELT

```mermaid
flowchart TD
    subgraph Traditional_ETL["Traditional ETL (Pre-Cloud Warehouses)"]
        E1["Extract from Source"] --> T1["Transform on External ETL Server"]
        T1 --> L1["Load Clean Data into Expensive Warehouse"]
    end
    subgraph Modern_ELT["Modern Lakehouse ELT (Databricks)"]
        E2["Extract from Source"] --> L2["Load Raw Data Immediately into Bronze (Cloud Object Storage)"]
        L2 --> T2["Transform Scalably Inside Databricks (Silver & Gold)"]
    end
```

#### 7.3.3.1 Why Modern Lakehouses Favor ELT
In traditional on-premises warehouses, compute and storage were expensive and tightly coupled, forcing teams to transform data *before* loading it (**ETL**). In modern cloud lakehouses, object storage is inexpensive and Spark compute is elastically scalable. Consequently, modern Databricks teams predominantly follow **ELT** (**Extract → Load raw into Bronze → Transform inside Databricks into Silver and Gold**), preserving raw data fidelity for replayability and future use cases.

## 7.4 Declarative ETL Pipelines: Delta Live Tables (`dlt`) to Lakeflow Pipelines (`pyspark.pipelines` / `dp`)

### 7.4.1 Project Organization Best Practices

When creating an ETL pipeline in Databricks (**New** → **ETL pipeline**), projects are structured into three logical folders to separate exploratory work from production code:
* **`Explorations/`:** Notebooks or scripts for exploratory data analysis (EDA) and inspecting raw source paths before writing pipeline logic.
* **`Transformations/`:** Production declarative pipeline files (e.g., `walmart-sales-etl.py`) defining Bronze, Silver, and Gold datasets.
* **`Utilities/`:** Reusable Python helper modules and shared functions imported across transformations.

### 7.4.2 Implementing a Medallion Pipeline in Python

In the course demonstration (`7.4`), the instructor builds a three-layer Medallion pipeline over `workspace.default.walmart_dataset` using Python. Note that while the transcript uses the legacy `dlt` module, Databricks has updated **Delta Live Tables (DLT)** to **Lakeflow pipelines** using the open-source **`pyspark.pipelines`** (`dp`) API. Both patterns are shown below so you can follow the course walkthrough and apply the current recommended API.

```mermaid
flowchart TD
    S["Source Table: workspace.default.walmart_dataset"] -->|spark.readStream| B["Bronze: walmart_bronze (Streaming Table)"]
    B -->|spark.readStream + Expectations + to_date| SL["Silver: walmart_silver (Streaming Table)"]
    SL -->|dlt.read / spark.read + groupBy + agg| G["Gold: gold_store_performance (Materialized View)"]
```

#### 7.4.2.1 Bronze Layer: Incremental Streaming Ingestion
Using `spark.readStream` inside a declarative table function enables **incremental processing**—the pipeline tracks processed offsets via checkpoints and reads only newly arrived records rather than reprocessing the entire historical dataset on every run, significantly reducing compute cost.

*Course Transcript Pattern (`dlt`):*
```python
import dlt

@dlt.table(name="walmart_bronze")
def walmart_raw():
    return spark.readStream.table("workspace.default.walmart_dataset")
```

*Current Recommended Lakeflow Pipelines Pattern (`dp`):*
```python
from pyspark import pipelines as dp

@dp.table(name="walmart_bronze")
def walmart_raw():
    return spark.readStream.table("workspace.default.walmart_dataset")
```

#### 7.4.2.2 Silver Layer: Standardization and Streaming Refinement
The Silver layer reads incrementally from `walmart_bronze`, parses string dates into native Spark `DateType` values using `to_date()`, and prunes unnecessary raw metadata columns while enforcing data quality rules.

*Course Transcript Pattern (`dlt`):*
```python
from pyspark.sql.functions import col, to_date

@dlt.table(name="walmart_silver")
@dlt.expect_or_drop("valid_sales", "weekly_sales > 0")
@dlt.expect("valid_store", "store IS NOT NULL")
def walmart_silver():
    return (
        dlt.read_stream("walmart_bronze")
        .withColumn("date", to_date(col("date"), "dd-MM-yyyy"))
        .select("store", "date", "weekly_sales", "holiday_flag", "temperature", "temp_category")
    )
```

*Current Recommended Lakeflow Pipelines Pattern (`dp`):*
```python
from pyspark import pipelines as dp
from pyspark.sql.functions import col, to_date

@dp.table(name="walmart_silver")
@dp.expect_or_drop("valid_sales", "weekly_sales > 0")
@dp.expect("valid_store", "store IS NOT NULL")
def walmart_silver():
    return (
        spark.readStream.table("walmart_bronze")
        .withColumn("date", to_date(col("date"), "dd-MM-yyyy"))
        .select("store", "date", "weekly_sales", "holiday_flag", "temperature", "temp_category")
    )
```

#### 7.4.2.3 Gold Layer: Full Aggregations and Materialized Views
Gold-layer tables typically compute full aggregations (e.g., grouping by `store` and `temp_category`, calculating total `weekly_sales` and average `temperature`, and sorting descending) rather than row-by-row streaming transforms. In the course transcript (`dlt`), `@dlt.table` with `dlt.read()` automatically creates a materialized view. In the current `dp` API, batch materialized views are declared explicitly with **`@dp.materialized_view`**.

*Course Transcript Pattern (`dlt`):*
```python
from pyspark.sql.functions import sum, avg, desc

@dlt.table(name="gold_store_performance")
def gold_store_performance():
    return (
        dlt.read("walmart_silver")
        .groupBy("store", "temp_category")
        .agg(
            sum("weekly_sales").alias("total_weekly_sales"),
            avg("temperature").alias("avg_temperature")
        )
        .orderBy(desc("total_weekly_sales"))
    )
```

*Current Recommended Lakeflow Pipelines Pattern (`dp`):*
```python
from pyspark import pipelines as dp
from pyspark.sql.functions import sum, avg, desc

@dp.materialized_view(name="gold_store_performance")
def gold_store_performance():
    return (
        spark.read.table("walmart_silver")
        .groupBy("store", "temp_category")
        .agg(
            sum("weekly_sales").alias("total_weekly_sales"),
            avg("temperature").alias("avg_temperature")
        )
        .orderBy(desc("total_weekly_sales"))
    )
```

### 7.4.3 Declarative Data Quality Expectations

Instead of writing verbose `if/else` branching and custom quarantine logging, declarative pipelines enforce data quality via decorators:

#### 7.4.3.1 `@dlt.expect_or_drop` / `@dp.expect_or_drop`
Validates a SQL boolean constraint (e.g., `weekly_sales > 0`). Records failing the condition are **automatically dropped** from the target table, and the dropped record count is logged in the pipeline event metrics.

#### 7.4.3.2 `@dlt.expect` / `@dp.expect`
Validates a constraint (e.g., `store IS NOT NULL`). Records failing the condition are **retained** in the target table, but the pipeline records a data quality warning in the metrics panel so engineers can monitor data health without halting downstream flows.

### 7.4.4 Automated DAG Generation and Pipeline Observability

#### 7.4.4.1 Visual Pipeline Dependency Graph
When the pipeline runs, Databricks parses the table declarations and automatically constructs a visual **Directed Acyclic Graph (DAG)** showing data lineage from `walmart_bronze` → `walmart_silver` → `gold_store_performance`, eliminating manual orchestration ordering.

#### 7.4.4.2 Streaming Tables vs. Materialized Views and Flow Metrics
* **Dataset Materialization:** In the demo run, `walmart_bronze` and `walmart_silver` are materialized as **Streaming Tables** (processing ~6.4k records incrementally), while `gold_store_performance` is materialized as a **Materialized View** (producing 126 aggregated store-temperature summary rows).
* **Observability:** The pipeline UI surfaces execution duration, initialization time, column schemas, refresh status, and row-level expectation pass/drop counts.

### 7.4.5 API Transition and Migration Guidance (`dlt` → `pyspark.pipelines` as `dp`)

Per official Databricks documentation (**What happened to Delta Live Tables (DLT)?**: `https://docs.databricks.com/aws/en/ldp/concepts/where-is-dlt` and **Lakeflow pipelines Python language reference**: `https://docs.databricks.com/aws/en/ldp/developer/python-ref`):

* **Current Product Naming:** **Delta Live Tables (DLT)** has been updated to **Lakeflow pipelines** (built on **Apache Spark Declarative Pipelines**, introduced in Apache Spark 4.1).
* **Deprecation & Compatibility Status:**
  * Existing pipelines using `import dlt` **continue to work** without requiring immediate migration.
  * However, **Databricks recommends adopting `from pyspark import pipelines as dp`** for all new pipelines to gain access to current Lakeflow features and open-source Apache Spark compatibility.
  * Specific legacy functions such as `dlt.create_target_table()` and `dlt.create_streaming_live_table()` are explicitly **deprecated** in favor of **`dp.create_streaming_table()`**.

| Pipeline Concept | Legacy Course Syntax (`dlt`) | Recommended Lakeflow Syntax (`dp`) | Scope / Notes |
| :--- | :--- | :--- | :--- |
| **Module Import** | `import dlt` | `from pyspark import pipelines as dp` | `dp` is standard in Apache Spark 4.1+ & Lakeflow |
| **Streaming Table** | `@dlt.table` (streaming DF) | `@dp.table` | Explicit streaming table definition |
| **Materialized View (Batch)** | `@dlt.table` (batch DF) | `@dp.materialized_view` | `dp` separates batch MVs from streaming tables |
| **Temporary View** | `@dlt.view` | `@dp.temporary_view` | Intermediate non-materialized query step |
| **Table Reads** | `dlt.read(...)` / `dlt.read_stream(...)` | `spark.read.table(...)` / `spark.readStream.table(...)` | Standard Spark DataFrame read APIs |
| **Quality Expectations** | `@dlt.expect(...)`, `@dlt.expect_or_drop(...)` | `@dp.expect(...)`, `@dp.expect_or_drop(...)` | Lakeflow extension on top of Spark DP |
| **Append Flow** | `@dlt.append_flow` | `@dp.append_flow` | Multi-source streaming appends |
| **CDC / Apply Changes** | `dlt.apply_changes(...)` | `dp.create_auto_cdc_flow(...)` | Lakeflow extension for SCD Type 1 / Type 2 |
| **Target Streaming Table** | `dlt.create_streaming_live_table(...)` *(Deprecated)* | `dp.create_streaming_table(...)` | Legacy `create_target_table` / `create_streaming_live_table` are deprecated |

**Certification Tip:** When studying from older DLT materials or taking the **Databricks Certified Associate Data Engineer** exam, recognize both `@dlt.table` (legacy) and `@dp.table` / `@dp.materialized_view` (Lakeflow / Spark Declarative Pipelines) as declarative pipeline constructs that automatically manage DAG dependencies, incremental checkpointing, and data quality expectations.

## 7.5 Pipeline Configuration, Execution Modes, and Operations

### 7.5.1 Execution Modes: Triggered vs. Continuous

#### 7.5.1.1 Triggered Mode
The pipeline runs on demand (manual trigger) or on a scheduled cadence (e.g., via Databricks Jobs). It processes all newly arrived data since the last checkpoint and then **shuts down compute**, minimizing cloud cost for batch and periodic incremental workloads.

#### 7.5.1.2 Continuous Mode
The pipeline runs persistently in the background, continuously ingesting and transforming incoming records with minimal latency. It is suited for real-time streaming SLAs where continuous compute cost is justified.

### 7.5.2 Governance, Compute, and Environment Settings

#### 7.5.2.1 Identity and Governance (`Run as`)
Pipeline settings expose **Pipeline ID**, **Pipeline Name**, **Pipeline Type**, **Creator/Owner**, and **`Run as`** configuration. The `Run as` identity determines the exact Unity Catalog permissions used when reading upstream tables and writing target datasets.

#### 7.5.2.2 Code Assets, Default Catalog/Schema, and Parameters
* **Code Assets:** Specifies the root project folder and transformation source files.
* **Default Location for Datasets:** Sets the target Unity Catalog **Catalog** and **Schema** where pipeline tables are published (configurable per environment, such as `dev` vs. `prod`).
* **Configuration Key-Value Pairs:** Injects runtime parameters (e.g., environment flags or source paths) into the pipeline.

#### 7.5.2.3 Compute Options: Serverless vs. Classic Clusters
* **Serverless Compute:** Managed automatically by Databricks (used in the course demo and Free Edition), eliminating cluster startup tuning and infrastructure management.
* **Classic Cloud Clusters:** Customer-configured compute clusters on AWS, Azure, or GCP when custom instance types, VPC rules, or specialized cluster policies are required.

#### 7.5.2.4 Notifications and Alerting
Engineers can configure automated email alerts triggered on **pipeline success**, **pipeline failure**, or **fatal errors**, enabling proactive incident response in production.

#### 7.5.2.5 Declarative Configuration Portability (JSON and YAML)
All pipeline settings can be viewed and exported as **JSON** or **YAML** definitions, supporting Infrastructure-as-Code (IaC) and CI/CD deployments across environments (e.g., Databricks Asset Bundles).

### 7.5.3 Development and Operational Controls

#### 7.5.3.1 Dry Run Validation
The **Dry Run** option validates pipeline syntax, resolves table references, and constructs the dependency DAG **without writing or modifying any target data**—ideal for safe pre-execution checks during development.

#### 7.5.3.2 Full Table Refresh, Scheduling, Sharing, and Collaboration
* **Run Pipeline / Full Refresh:** Executes incremental updates normally, or triggers a **full table refresh** to recompute all tables from scratch after breaking logic changes.
* **Schedule & Share:** Integrates with Databricks Jobs for automated scheduling and allows sharing pipeline visibility/permissions across teams.
* **Side Panels:** Includes the **Pipeline Graph**, **Comments** for team collaboration, **Version History** for tracking code edits, **Pipeline Information** metadata, and the **Databricks Assistant** for AI-assisted pipeline authoring.

## 7.6 Business Intelligence and Self-Service Analytics: AI/BI Dashboards and Genie

### 7.6.1 Building Interactive AI/BI Dashboards

#### 7.6.1.1 Connecting Datasets (`Data` Tab)
Databricks **AI/BI Dashboards** allow teams to build interactive visual reports directly over governed lakehouse tables without exporting data to third-party servers:
1. Select **Create Dashboard** (or **Import Dashboard**) and name the workspace (e.g., `Walmart Dashboard`).
2. Open the **Data** tab → **Add Data Source**, and select governed tables such as `walmart_dataset`, `gold_monthly_sales`, and `gold_sales_by_store`. Databricks executes background queries to validate connectivity and load schema metadata.

#### 7.6.1.2 Dashboard Editor Canvas Tools
The canvas editor mirrors standard BI tools (Power BI, Tableau) with core controls:
* **Move Tool:** Reposition and resize dashboard widgets.
* **Add Visualization:** Configure charts (Line, Bar, Line Forecast, etc.) bound to attached datasets.
* **Add Text Box:** Document dashboard titles, KPI definitions, and methodology notes.
* **Add Filters:** Provide interactive cross-filtering controls for business stakeholders.

#### 7.6.1.3 Trend and Seasonality Analysis
* **Holiday Impact:** Plotting `holiday_flag` (X-axis) against `weekly_sales` (Y-axis) reveals higher sales during holiday weeks relative to non-holiday weeks.
* **Monthly Seasonality (`gold_monthly_sales`):** Plotting `month` vs. `monthly_sales` demonstrates a clear annual cycle—lower sales at the start of the year, gradual growth, and a sharp **December peak** driven by year-end holiday shopping.

#### 7.6.1.4 Accelerating Chart Creation with the Databricks AI Assistant
Instead of manually configuring axes and aggregations, users can prompt the **Databricks AI Assistant** directly on the canvas (e.g., *"visualize sales trends by store"*). The assistant inspects the attached `gold_sales_by_store` dataset and generates the visualization automatically—revealing all 45 stores and highlighting top performers such as Store 20 and Store 4.

### 7.6.2 Natural-Language Analytics with AI/BI Genie

#### 7.6.2.1 Creating a Genie Space Over Governed Datasets
**AI/BI Genie** is Databricks' conversational analytics assistant that translates natural-language business questions into SQL queries over Unity Catalog datasets. Selecting **Genie** → **New** and attaching `walmart_dataset` initializes a dedicated Genie Space, complete with an auto-generated dataset summary and suggested starter questions.

#### 7.6.2.2 Suggested Prompts and Ad-Hoc Natural-Language Querying
* **Suggested Question Example:** Asking *"What is the distribution of stores in the dataset?"* returns a verified analytical breakdown: **45 stores** total, with **143 records per store**, confirming uniform data collection.
* **Ad-Hoc Question Example:** Asking *"What are the key trends in weekly sales over time across all stores?"* prompts Genie to synthesize multi-year seasonal fluctuations, identifying major **Christmas week** spikes (reaching approximately **$18.93M** in 2010, with a corresponding peak in 2011).

#### 7.6.2.3 Automated Query Generation and Exportable Insights
Behind the scenes, Genie generates and executes SQL against the attached dataset, returning both narrative explanations and interactive charts that can be customized or downloaded as **PNG images**.

#### 7.6.2.4 Enterprise Privacy Boundary
All Genie queries, metadata inspection, and analyses execute **inside the governed Databricks platform boundary**—enterprise data is not exposed to external public large language models, preserving Unity Catalog security and compliance.

Official verification paths:
* **AI/BI Dashboards:** `https://docs.databricks.com/en/dashboards/index.html`
* **AI/BI Genie:** `https://docs.databricks.com/en/genie/index.html`
