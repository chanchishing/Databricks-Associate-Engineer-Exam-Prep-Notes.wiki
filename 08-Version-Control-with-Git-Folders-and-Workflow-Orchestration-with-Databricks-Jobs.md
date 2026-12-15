# 8. Module 8: Version Control with Git Folders and Workflow Orchestration with Databricks Jobs

## 8.1 Source Control and CI/CD Foundations: Connecting GitHub with Databricks

### 8.1.1 Why Version Control Matters in Production Data Engineering

#### 8.1.1.1 Limitations of Workspace-Only Asset Management
During exploratory learning, notebooks, ETL pipelines, and dashboards are often created and edited directly inside the Databricks workspace. In production software and data engineering environments, however, managing code exclusively inside an interactive workspace introduces significant operational risks:
* **Lack of Change History & Auditing:** Without Git commits, tracking who modified a transformation, why it changed, or rolling back to a known-good state is difficult.
* **Limited Collaboration & Code Review:** Multiple engineers editing shared workspace notebooks lack structured branching, pull requests (PRs), and peer review workflows.
* **Local-to-Cloud Friction:** Engineers typically develop and test modular code locally or in remote repositories, pushing versioned updates rather than logging into the Databricks UI for every edit.

#### 8.1.1.2 Supported Git Providers
Databricks provides native **Git integration** (via **Databricks Git folders**, formerly known as Databricks Repos) supporting major cloud and self-hosted Git providers:
* **GitHub** (used in the course walkthrough)
* **GitLab**
* **Bitbucket**
* **Azure DevOps**
* **AWS CodeCommit**

### 8.1.2 Configuring Git Credentials in Databricks Settings

#### 8.1.2.1 Navigating to Linked Accounts and Git Integration
Before linking a repository to the workspace, you must register your Git credentials in your user profile:
1. Click your **Profile Icon** in the top-right corner of the Databricks workspace and select **Settings**.
2. Navigate to **Linked Accounts** → **Git integration**.
3. Click **Add Git Credentials** and select your Git provider (e.g., **GitHub**), optionally assigning a descriptive nickname (e.g., `ThinkMix Dheeraj`).

#### 8.1.2.2 Authentication Methods: Link with Web vs. Personal Access Token (PAT)
Databricks supports two primary credential mechanisms when linking GitHub:
* **Link with Web (OAuth):** The simplest interactive setup. Provided you are already signed into GitHub in your browser, clicking **Link** authenticates via OAuth without manually generating or rotating static tokens.
* **Personal Access Token (PAT):** Requires generating a scoped token from your Git provider. This method is typically used in headless, automated, or fine-grained enterprise security workflows.

#### 8.1.2.3 Authorizing Repository Access via GitHub App Configuration
After linking your GitHub account, click **Configure GitHub** to install and authorize the Databricks GitHub application. GitHub prompts you to grant repository permissions either to **All repositories** or to **Selected repositories**. Once authorized, Databricks can read repository metadata and push/pull code changes on your behalf.

### 8.1.3 Working with Databricks Git Folders

```mermaid
flowchart TD
    A["1. Configure Git Credentials (Settings -> Linked Accounts -> Git integration)"] --> B["2. Authorize Repository Access (GitHub App)"]
    B --> C["3. Create Remote GitHub Repository (e.g., databricks-course-data)"]
    C --> D["4. Workspace: Create -> Git Folder (Paste Repository URL)"]
    D --> E["5. Develop & Migrate Assets (README.md, Notebooks, Dashboards, Pipelines)"]
    E --> F["6. Open Git Changes Panel -> Commit & Push to main Branch"]
```

#### 8.1.3.1 Creating a Remote Repository and Linking a Git Folder
To bind a remote repository to your Databricks workspace:
1. Create a new repository on GitHub (e.g., `databricks-course-data`) and copy its HTTPS repository URL.
2. Return to the Databricks **Workspace**, click **Create** → **Git folder**.
3. Paste the **Git repository URL**, verify the **Git provider** (`GitHub`), and click **Create Git Folder**.
4. Databricks clones the remote repository into a linked **Git folder** inside your workspace.

#### 8.1.3.2 Creating Files (`README.md`) with Databricks AI Assistant
Inside the newly linked Git folder, clicking **Open in Editor** allows you to create standard repository documentation such as a `README.md` file describing the project purpose, structure, and usage instructions. You can use the **Databricks AI Assistant** directly inside the editor (e.g., *"Create a README file for the Databricks course repository that explains that this repository contains all the source code used in this course"*), review the generated markdown, and accept the changes.

#### 8.1.3.3 Migrating Existing Workspace Assets into Version Control
Existing workspace artifacts—such as PySpark/SQL notebooks, AI/BI dashboards, and declarative pipeline configurations—can be brought under version control simply by **dragging and dropping** (moving) them from regular workspace folders into the linked Git folder.

#### 8.1.3.4 Commit and Push Lifecycle to the Remote Branch
Once files are created or moved into the Git folder:
1. Open the **Git** panel (branch/changes icon) inside the workspace editor.
2. Verify in the panel's **Settings** that your configured **Git Credentials** are selected.
3. Review the list of newly detected uncommitted changes.
4. Enter a descriptive commit message (e.g., `"add readme file"` or `"added Databricks course demo files"`) and click **Commit and push**.
5. Refreshing the GitHub repository in your browser confirms that all notebooks, dashboards, and configuration files are synchronized to the `main` branch and ready for team collaboration or local cloning.

Official verification path:
* Refer to official Databricks Git folders documentation: `https://docs.databricks.com/en/repos/index.html`

## 8.2 Orchestration Concepts in Databricks

### 8.2.1 The Need for Workflow Orchestration

#### 8.2.1.1 Coordinating Multi-Step Pipeline Dependencies Without Manual Intervention
While individual notebooks and Delta tables are effective for development, production data platforms rarely consist of a single standalone script. An end-to-end Medallion workflow typically requires executing multiple dependent steps in a strict sequence:
1. Ingest raw data from external sources into a **Bronze** table.
2. Clean, validate, and standardize records into a **Silver** table.
3. Compute business-level aggregations and dimensional models in **Gold** tables for BI dashboards and ML models.

Running each notebook manually in order does not scale in production. **Orchestration** is the process of automating, scheduling, and managing a sequence of tasks and their dependencies so pipelines execute reliably without manual intervention.

### 8.2.2 Databricks Jobs (Lakeflow Jobs) Overview

#### 8.2.2.1 Supported Task Payloads
In Databricks, workflow orchestration is handled by **Databricks Jobs** (also referred to as **Lakeflow Jobs** in current Databricks documentation). A single job can orchestrate one or more tasks running diverse payloads, including:
* **Notebooks** (Python, SQL, Scala, R)
* **Python scripts** (`.py` files)
* **Declarative ETL / Delta Live Tables pipelines**

#### 8.2.2.2 Execution Patterns: Manual, Scheduled, and Dependency-Driven
Databricks Jobs support flexible execution models:
* **On-Demand / Manual Execution:** Triggered ad-hoc via **Run now** for testing or backfills.
* **Time-Based Schedules:** Executed automatically on recurring intervals (daily, hourly, or custom cron schedules).
* **Dependency-Driven Workflows:** Tasks are arranged as a Directed Acyclic Graph (DAG) where downstream tasks (e.g., Silver, Gold) execute only after upstream tasks (e.g., Bronze) succeed.

```mermaid
flowchart TD
    T["Trigger (Manual / Schedule / File Arrival / Table Update)"] --> J["Databricks Job Orchestrator"]
    J --> B["Task 1: Bronze Ingestion (Notebook / Pipeline)"]
    B -->|On Success| S["Task 2: Silver Cleaning & Validation"]
    S -->|On Success| G["Task 3: Gold Aggregations & BI Refresh"]
    B -->|On Failure| R["Automatic Retry / Alert Notification (Email / Webhook)"]
    S -->|On Failure| R
    G -->|On Failure| R
```

### 8.2.3 Centralized Observability and Fault Tolerance

#### 8.2.3.1 Unified Run Monitoring, Logs, Failure Diagnostics, and Automatic Retries
Databricks Jobs provide a centralized operational control plane for production reliability:
* **Run History & Logs:** Track every historical and active job run, inspect per-task execution duration, and view standard output (`stdout`) and stack traces directly in the UI.
* **Failure Diagnostics:** Rapidly pinpoint which task in a multi-step workflow failed and why.
* **Automatic Retries:** Configure retry policies so transient failures (such as temporary network or cluster hiccups) recover automatically without waking on-call engineers.

Official verification path:
* Refer to official Databricks Jobs documentation: `https://docs.databricks.com/en/jobs/index.html`

## 8.3 Creating, Parameterizing, and Scheduling Databricks Jobs

### 8.3.1 Navigating Jobs and Pipelines and Configuring a Task

#### 8.3.1.1 Selecting Task Types, Workspace Source Paths, and Serverless Compute
To create and configure an automated job in the Databricks UI:
1. Open **Jobs and Pipelines** from the left-hand navigation sidebar. (This unified view displays both existing **Jobs** and **Declarative/DLT Pipelines** in the workspace.)
2. Click **Create Job** and assign a descriptive job name (e.g., `ThinkNICS job`).
3. Configure the initial task:
   * **Task name:** e.g., `ThinkNICS_task`.
   * **Type:** Select **Notebook** (or another supported task type).
   * **Source:** Select **Workspace** (for workspace-stored notebooks) or **Git provider** (for version-controlled repositories).
   * **Path:** Browse and select the target notebook (e.g., a Python notebook printing a greeting and `datetime.now()`).
   * **Compute:** Select **Serverless** compute (available in Free/Serverless editions) or attach a dedicated Job Cluster for production workloads.

#### 8.3.1.2 Environment, Libraries, Tags, and `Run as` Identity Metadata
Each job and task exposes governance and operational metadata in the right-hand details panel:
* **Environment & Libraries:** Configure Python dependencies and runtime environment settings per task.
* **Job Metadata:** Displays **Job ID**, **Creator**, and **Run as** identity (which governs the Unity Catalog permissions under which the job executes).
* **Tags:** Key-value labels used for cost attribution, team ownership, and resource filtering.

#### 8.3.1.3 Integrating Git-Backed Code Directly into Job Tasks
Rather than pointing production jobs at mutable personal workspace folders, jobs can reference a remote **Git repository** (configured under **Git settings**), ensuring production workflows execute only tested, version-controlled commits from a designated branch (such as `main`).

### 8.3.2 Dynamic Job Parameterization

#### 8.3.2.1 Defining Key-Value Task Parameters in the Job UI
To make notebooks reusable across environments (`dev`, `prod`) or dates without hardcoding values, Databricks Jobs allow passing **Parameters** as key-value pairs in the task configuration (for example, key `my_var` with value `dhiraj`).

#### 8.3.2.2 Why OS Environment Variables (`os.environ`) Return `None` for Job Parameters
A common pitfall for developers with a traditional Python/API background is attempting to read Databricks Job parameters using Python's `os` module (e.g., `os.getenv("my_var")` or `os.environ.get("my_var")`). Because job task parameters are injected through the Databricks notebook widget context rather than as OS-level shell environment variables, `os.getenv("my_var")` returns `None`.

#### 8.3.2.3 Retrieving Job Parameters via `dbutils.widgets.get(...)`
To retrieve parameters passed from a Databricks Job inside a Python notebook, use **Databricks Utilities (`dbutils.widgets`)**:

```python
# Retrieve parameter injected by Databricks Job task configuration
name = dbutils.widgets.get("my_var")
print(f"Hi from {name}")
```

* **Interactive Execution Note:** If you run `dbutils.widgets.get("my_var")` interactively in a notebook before any widget named `my_var` has been created or passed by a job, Databricks raises an error (`InputWidgetNotDefined`). When triggered via the Databricks Job (via **Run now** or a schedule), the job runtime automatically supplies `my_var`, and the notebook outputs `"Hi from dhiraj"`.

#### 8.3.2.4 Parameter Precedence Between Job/Task-Level and Trigger-Level Overrides
Parameters can be defined at the task/job level as well as at the schedule/trigger level. If you attempt to define the same parameter key in the trigger configuration when it already exists on the job/task, Databricks warns that the parameter already exists and specifies that the **trigger-level (or run-level) parameter takes priority**, overriding the default task value for that execution.

### 8.3.3 Reliability Controls: Notifications and Retries

#### 8.3.3.1 Alerting via Email or Webhooks on `Start`, `Success`, and `Failure` Events
Under the **Notifications** section (configurable at both the task level and job level), engineers can register **Email** addresses or **Webhooks** (e.g., Slack, PagerDuty, Microsoft Teams) to receive automated alerts when a job or task:
* **Starts**
* **Succeeds**
* **Fails** (most critical for production SLA monitoring)

When configured, Databricks sends a subscription confirmation email and delivers real-time status notifications on each run.

#### 8.3.3.2 Configuring Automatic Retry Policies for Transient Failures
Under **Retries**, you can define how many times Databricks should automatically re-attempt a failed task (and the backoff interval). Depending on the configuration, Databricks supports automatic retries (e.g., up to 4 retries by default in the job task policy) to handle transient infrastructure or network glitches.

### 8.3.4 Trigger Types and Execution Monitoring

```mermaid
flowchart TD
    T["Add Trigger in Databricks Job"] --> T1["Schedule (Simple: 1x/day | Advanced: Cron & Timezone)"]
    T --> T2["File Arrival (Event-driven on Cloud Storage / Volume)"]
    T --> T3["Table Update (Triggered on Unity Catalog Table Change)"]
    T --> T4["Continuous (Always-on Streaming / Low-latency Loop)"]
    T1 --> E["Execute Task with dbutils.widgets Parameters"]
    T2 --> E
    T3 --> E
    T4 --> E
    E --> M["Monitor Run Logs, Status, and Email/Webhook Alerts"]
```

Under **Schedules & Triggers** → **Add Trigger**, Databricks supports four primary trigger types:

#### 8.3.4.1 Schedule Triggers: Simple vs. Advanced
* **Simple:** Configures a straightforward, once-per-day execution at a chosen time.
* **Advanced:** Exposes full recurring **cron-style** scheduling (minute/hour/day/week intervals) with explicit **Time Zone** selection (e.g., scheduling a job to run daily at a specific UTC or local time).

#### 8.3.4.2 File Arrival Triggers
Automatically triggers the job whenever new files land in a specified cloud storage location or Unity Catalog Volume—ideal for event-driven Bronze ingestion without polling clusters.

#### 8.3.4.3 Table Update Triggers
Automatically triggers downstream jobs whenever specified upstream **Unity Catalog tables** are updated, enabling reactive Bronze → Silver → Gold orchestration across decoupled jobs.

#### 8.3.4.4 Continuous Triggers
Ensures a job remains continuously running, automatically restarting if it exits or encounters a transient failure—designed for always-on streaming workloads.

#### 8.3.4.5 Inspecting Active and Completed Runs (`Run now` vs. Scheduled Runs)
Once saved, a job executes automatically when its trigger fires, or immediately when you click **Run now**. Clicking an active or completed run in the **Runs** tab opens the task execution view, displaying:
* Run status (`Running`, `Succeeded`, `Failed`) and duration.
* Rendered notebook output (`stdout`, timestamps, and parameterized messages such as `Hi from dhiraj`).
* Corresponding email notifications confirming job start and completion.

Official verification path:
* Refer to official Databricks Utilities (`dbutils.widgets`) and Job Triggers documentation: `https://docs.databricks.com/en/dev-tools/databricks-utils.html` and `https://docs.databricks.com/en/jobs/triggers.html`
