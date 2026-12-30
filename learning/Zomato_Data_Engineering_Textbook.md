# Zomato AI Data Engineering Pipeline - Complete Textbook

# PART 1: UNDERSTANDING THE PROJECT

Welcome to the Zomato AI Data Engineering Pipeline textbook! This guide is designed to deconstruct your exact codebase so you understand the "why" and "how" behind every line of code, not just the "what". 

Let's start from the top.

---

## Chapter 1: Project Overview

### What business problem is this project solving?
In the real world, a food delivery company like Zomato generates massive amounts of operational data every day: customer orders, restaurant metrics, user reviews, and delivery logistics. 
However, raw data sitting in a database isn't useful by itself. The business needs to answer critical questions:
- *What is our daily Gross Merchandise Value (GMV) per city?*
- *Which restaurants have the highest cancellation rates?*
- *What are customers actually complaining about in their reviews?*

This project solves this by building an end-to-end **Data Engineering and AI Pipeline**. It takes messy, raw data, cleans it, structures it for analytics, and even uses Artificial Intelligence (LLMs) to automatically classify customer complaints and allow business users to "chat" with the database.

### What is the final output of the pipeline?
The pipeline produces three main outputs:
1. **Analytics-ready Datasets (Marts):** Clean tables in Snowflake (e.g., `MART_DAILY_CITY_REVENUE`) that a BI tool (like Tableau or PowerBI) can plug into.
2. **AI-Enriched Data:** A table where customer reviews have been read by an AI (Gemini) and tagged with sentiments and key issues.
3. **Interactive AI Apps:** Streamlit applications (`rag_chat.py` and `text_to_sql.py`) that allow business users to ask questions in plain English and get answers powered by your data.

### The Complete End-to-End Architecture
Here is exactly how data moves through your system:

```mermaid
flowchart LR
    A[Raw CSV Data] --> B[AWS S3 Stage]
    B -->|Airflow COPY INTO| C[Snowflake RAW]
    C -->|dbt| D[Snowflake STAGING]
    D -->|dbt| E[Snowflake MARTS]
    E --> F[AI Apps & Analytics]
```

**Role of Every Major Technology in Your Project:**
- **Raw Data (CSVs):** Represents operational data dumped from an OLTP application (like a Postgres database used by the Zomato app).
- **AWS S3 (Implied via Snowflake External Stage):** The cloud storage acting as a Data Lake where raw files are dropped.
- **Snowflake:** The Cloud Data Warehouse. It provides the compute power and storage to hold and process the data.
- **dbt (Data Build Tool):** The SQL transformation engine. It takes the raw data in Snowflake, cleans it, and joins it into business-ready tables.
- **Python / Gemini LLM:** Used for AI enrichment (reading reviews and classifying them) and building user interfaces (Streamlit).
- **Apache Airflow:** The orchestrator. It is the "clock" that ensures the pipeline runs in the correct order every day (Load -> Transform -> Enrich).

---

## Chapter 2: Data Engineering Fundamentals

Before diving into code, let's map industry theory to your project.

### ETL vs. ELT
- **Theory:** **ETL** (Extract, Transform, Load) means data is transformed *before* it is loaded into the warehouse (using a separate server). **ELT** (Extract, Load, Transform) means raw data is loaded directly into the warehouse, and the warehouse's own compute power is used to transform it.
- **In your project:** You built an **ELT** pipeline. 
  - **Extract & Load:** You take raw CSVs and load them directly into the `ZOMATO.RAW` schema without changing them.
  - **Transform:** You use dbt to run SQL inside Snowflake to transform the data into the `STAGING` and `MARTS` schemas.

### Batch Processing vs. Streaming
- **Theory:** **Batch processing** runs on a schedule (e.g., once a day) processing large chunks of data. **Streaming** processes data continuously in real-time as it arrives.
- **In your project:** This is a **Batch Processing** pipeline. Look at your `zomato_batch.py` DAG: you explicitly defined `schedule="@daily"`.

### Data Warehouse vs. Data Lake vs. Lakehouse
- **Theory:** A **Data Lake** stores raw, unstructured/structured files (like AWS S3). A **Data Warehouse** stores structured, relational data optimized for fast analytical queries (like Snowflake).
- **In your project:** You are using the External Stage (`@ZOMATO_RAW_STAGE`) as a Data Lake, and Snowflake as the Data Warehouse.

### OLTP vs. OLAP
- **Theory:** **OLTP** (Online Transaction Processing) databases handle fast, row-by-row inserts (e.g., the actual database recording a user's Zomato order in real-time). **OLAP** (Online Analytical Processing) databases handle massive aggregations across millions of rows (e.g., calculating total revenue for the year).
- **In your project:** Snowflake is your **OLAP** system. The raw CSVs represent the output from an OLTP system.

---

## Chapter 3: AWS Fundamentals

While you might not have explicitly written Terraform code for AWS, your project relies heavily on cloud object storage concepts through Snowflake's External Stage. In real-world data engineering, AWS S3 is the industry standard for landing raw data.

### S3 (Simple Storage Service)
- **What it is:** S3 is an object storage service. Unlike your laptop's file system (which uses directories and blocks), S3 stores data as "objects" in a flat structure inside "buckets".
- **Bucket:** The top-level container (e.g., `zomato-raw-data-bucket`). It must have a globally unique name.
- **Object:** The actual file (e.g., `orders.csv`).
- **Key:** The full path to the object (e.g., `raw/2024/01/01/orders.csv`). S3 doesn't actually have folders; the slashes in the Key just make it *look* like folders.

### How S3 is used in your project
In your Airflow DAG (`zomato_batch.py`), you run commands like:
`COPY INTO ZOMATO.RAW.restaurants FROM @ZOMATO.RAW.ZOMATO_RAW_STAGE/restaurants/`

Behind the scenes, `@ZOMATO_RAW_STAGE` is a Snowflake object that points securely to an S3 bucket (or similar cloud storage). The files in your `data/` folder (like `restaurants.csv`) are uploaded to this bucket, and Snowflake pulls them in.

> [!TIP]
> **Interview Perspective:** If an interviewer asks "Where does your raw data live?", the best answer is: *"The raw operational data is extracted as CSV files and lands in a cloud object storage bucket (like AWS S3). We then use a Snowflake External Stage to securely access this bucket and bulk load the data into our RAW schema using the COPY INTO command."*

---

## Chapter 4: Snowflake Fundamentals

Snowflake is the heart of your pipeline. Let's break down its architecture and how your project specifically maps to it.

### Snowflake Architecture
Snowflake's biggest selling point is the **separation of storage and compute**.
1. **Storage Layer:** Where the actual bits and bytes of your data live. You pay for how much data you store.
2. **Compute Layer (Virtual Warehouses):** Clusters of servers that execute your SQL queries. You pay for how long they run. They can be turned on and off instantly without affecting your storage.
3. **Cloud Services Layer:** The "brain" that handles authentication, metadata, and query parsing.

### The Hierarchy in Your Project
In Snowflake, objects follow a strict hierarchy: **Account → Database → Schema → Object (Table/View)**

Based on your project's `dbt_project.yml` and Python scripts, your hierarchy looks like this:

- **Account:** Your unique Snowflake URL.
- **Database:** `ZOMATO`
- **Schemas:**
  - `RAW`: Where the untransformed data from S3 lands.
  - `STAGING`: Created by dbt. Contains lightly cleaned views of the raw data.
  - `MARTS`: Created by dbt. Contains heavy aggregations (tables) ready for BI.
  - `AI`: Created by `enrich_reviews.py`. Contains the LLM output.
- **Virtual Warehouse:** `ZOMATO_WH` (Used in `zomato_batch.py` and `enrich_reviews.py` to process queries).

### Tables vs. Views
- **Table:** Physically stores data on a disk. (e.g., your MARTS tables like `fct_orders`). Querying it is fast, but it costs storage.
- **View:** A saved SQL query. It does not store data itself; it runs the query dynamically when called. (e.g., your STAGING models). Querying it requires compute, but it saves storage and always reflects the latest underlying data.

---

## Chapter 5: How AWS and Snowflake Work Together

This is a critical gap for many beginners. Let's explain exactly what happens when your Airflow DAG runs the `COPY INTO` command.

### The Problem
Your data is sitting in an AWS S3 bucket. Your compute power is in Snowflake. S3 is secure; it won't just let anyone download data. Snowflake needs a way to prove it has permission to read the bucket.

### The Solution: Storage Integrations and Stages
In a production setup, the connection works like this:

1. **IAM Role (AWS):** You create a specific identity in AWS that has "Read Only" access to the specific S3 bucket.
2. **Storage Integration (Snowflake):** You tell Snowflake about this IAM role. Snowflake generates an external ID. You put this external ID back into AWS. Now, they trust each other. *Snowflake authenticates with AWS securely without hardcoding passwords.*
3. **External Stage (Snowflake):** You create an object in Snowflake called an External Stage (`@ZOMATO_RAW_STAGE`). This stage acts as a "pointer" or a "window" directly into the S3 bucket.

### What happens when `COPY INTO` executes?
Let's analyze this exact line from your Airflow DAG (`zomato_batch.py`):
`COPY INTO ZOMATO.RAW.orders FROM @ZOMATO.RAW.ZOMATO_RAW_STAGE/orders/`

1. Airflow sends this SQL string to Snowflake using the `ZOMATO_WH` virtual warehouse.
2. The `ZOMATO_WH` wakes up (if it was suspended).
3. The warehouse looks at the `@ZOMATO_RAW_STAGE/orders/` window and reaches into AWS S3.
4. Because the Storage Integration proves Snowflake's identity, AWS allows the download.
5. Snowflake reads the CSV files in parallel across multiple compute nodes.
6. Snowflake inserts the rows into the physical table `ZOMATO.RAW.orders`.
7. Once finished, the data is physically stored in Snowflake's optimized columnar format.

> [!IMPORTANT]
> **What happens if a file format is wrong?**
> In your DAG, some tables have `ON_ERROR='CONTINUE'`. This means if Snowflake encounters a bad row in the CSV (e.g., text in an integer column), it will skip that row and continue loading the rest of the file. If you omit this (as you did for the `orders` table), Snowflake will fail the entire load if a single row is corrupted. This is a deliberate design choice you must be able to explain!


---

# PART 2: SQL & dbt DEEP DIVE

## Chapter 6: SQL Used in the Project

In Data Engineering, you must go beyond simple `SELECT * FROM table`. Let's analyze the exact syntax used in your dbt models and why it was used over simpler alternatives.

### 1. Data Cleaning (`stg_orders.sql`)
```sql
trim(coalesce(regexp_substr(restaurant_city, '[^,]+$'), restaurant_city)) as city
```
**Meaning & Why it exists:** Raw text data from applications is often messy. 
- `regexp_substr(restaurant_city, '[^,]+$')`: This is a regular expression. It extracts the last word after the final comma. For example, if the city is "Koramangala, Bangalore", it extracts " Bangalore".
- `coalesce(expr1, expr2)`: If the first expression is NULL (meaning there was no comma), it defaults to the second expression (the original `restaurant_city`).
- `trim(...)`: Removes any accidental leading or trailing spaces (e.g., changing " Bangalore" to "Bangalore").

### 2. Derived Boolean Flags (`stg_orders.sql`)
```sql
(order_status='Delivered') as is_delivered
```
**Meaning:** Instead of using a bulky `CASE WHEN` statement, Snowflake allows you to evaluate a condition directly into a boolean (`TRUE` or `FALSE`). This makes downstream aggregations much easier.

### 3. Safe Aggregations (`mart_daily_city_revenue.sql`)
```sql
round(div0(count_if(order_status='Cancelled'), count(*)), 4) as cancel_rate,
sum(iff(is_delivered, sales_amount, 0)) as gmv
```
**Meaning & Why it exists:**
- `count_if(condition)`: A Snowflake-specific function that is cleaner than `sum(case when condition then 1 else 0 end)`.
- `div0(numerator, denominator)`: Division by zero is a classic cause of pipeline failure. `div0` safely returns `0` instead of throwing an error if `count(*)` is zero.
- `iff(condition, true_value, false_value)`: A shorter version of `IF/ELSE`. Here, if the order is delivered, it adds the `sales_amount` to the GMV; otherwise, it adds `0`.

---

## Chapter 7: dbt Fundamentals

### What problem does dbt solve?
Before dbt, data engineers wrote massive, thousands-of-lines-long SQL stored procedures to transform data. They were impossible to test, had no version control, and were a nightmare to debug. 
**dbt (Data Build Tool)** solves this by treating SQL like application code. You write modular `SELECT` statements, and dbt handles the wrapping (creating tables/views) and execution order.

### Your dbt Project Structure (`zomato/`)
- `dbt_project.yml`: The brain of the project. It tells dbt what the project is called, where the folders are, and global configurations. In your file, you define that `staging` models materialize as `view` and `marts` models as `table`.
- `models/`: Where your SQL logic lives.
- `macros/`: Reusable SQL functions (using Jinja).
- `tests/`: Custom data quality rules.

---

## Chapter 8: dbt Models

A dbt model is simply a `.sql` file containing a single `SELECT` statement. When you run `dbt run`, dbt wraps your `SELECT` in a `CREATE VIEW` or `CREATE TABLE` and runs it in Snowflake.

### Materializations
In your project, you use three types of materializations:
1. **View (`staging`):** Does not store data. It's just a saved query. Good for lightweight cleaning.
2. **Table (`marts`):** Physically stores the data. Good for heavy aggregations that BI tools query frequently.
3. **Incremental (`fct_orders.sql`):** 
   ```sql
   {{ config(materialized='incremental', unique_key='order_id', incremental_strategy='merge') }}
   ```
   **Deep Dive:** A normal table rebuilds from scratch every day. If you have 1 billion orders, rebuilding takes hours. An incremental model only processes *new* data. 
   - `unique_key='order_id'`: Tells dbt how to identify existing rows.
   - `incremental_strategy='merge'`: Tells dbt to update the row if the `order_id` already exists, and insert it if it doesn't.

### Dependency Management: `ref()`
```sql
from {{ ref('stg_orders') }}
```
**Why it exists:** Instead of hardcoding `FROM ZOMATO.STAGING.STG_ORDERS`, you use the Jinja function `ref()`. 
1. It automatically resolves the correct database/schema based on your environment (Dev vs. Prod).
2. It builds a **Dependency Graph**. dbt knows that `fct_orders` relies on `stg_orders`, so it automatically runs `stg_orders` *first*.

---

## Chapter 9: dbt Staging, Intermediate, and Mart Layers

Your project follows industry-standard layering. Let's trace a piece of data through your exact implementation:

### 1. Source Data (The Input)
The data lands in `ZOMATO.RAW.orders`. It has raw column names and dirty data.

### 2. Staging Layer (`stg_orders.sql`)
- **Purpose:** 1:1 mapping with the raw data. The goal is light cleaning: renaming columns, casting data types, and standardizing values.
- **Transformation:** Renames `user_id` to `customer_id`. Cleans up `restaurant_city` using RegEx. Creates boolean flags.
- **Output:** A View (`ZOMATO.STAGING.STG_ORDERS`).

### 3. Mart Layer (`fct_orders.sql` and `mart_daily_city_revenue.sql`)
- **Purpose:** Business-level logic and heavy aggregations. This is what data analysts actually query.
- **Transformation (Fact Table):** `fct_orders` takes the staging data and incrementally merges it into a massive historical table.
- **Transformation (Aggregated Mart):** `mart_daily_city_revenue` groups the fact table by `date` and `city` to calculate GMV and cancel rates.
- **Output:** Tables (`ZOMATO.MARTS.FCT_ORDERS`, `ZOMATO.MARTS.MART_DAILY_CITY_REVENUE`).

---

## Chapter 10: dbt YAML Files

YAML (`.yml`) files in dbt are configuration files. They define the "metadata" of your project.

### Sources (`_sources.yml`)
```yaml
sources:
  - name: raw
    database: ZOMATO
    schema: RAW
    tables:
      - name: orders
```
**Why it exists:** Instead of hardcoding the raw database schema in your SQL, you define it here. In `stg_orders.sql`, you write `from {{ source('raw', 'orders') }}`. If your company ever moves the raw data to a different database, you only change this YAML file, and all SQL models automatically update.

### Model Configurations (`_marts.yml`)
This file defines properties and tests for your mart models. We will cover the testing aspect in Chapter 12.

---

## Chapter 11: dbt Macros and Jinja

Jinja is a templating language. It allows you to write Python-like code (loops, variables, if-statements) *inside* your SQL files.

### Analyzing `generate_schema_name.sql`
In your `macros/` folder, you have a file that looks like this:
```jinja
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}{{ target.schema }}
    {%- else -%}{{ custom_schema_name | trim }}{%- endif -%}
{%- endmacro %}
```
**What does this do?** 
By default, if dbt builds a model in the `staging` folder, it tries to name the schema in Snowflake as `<target_schema>_staging` (e.g., `DEV_STAGING`). 
This macro overrides dbt's default behavior. It says: "If a custom schema name is defined (like 'staging'), just use that exact name directly. Ignore the default prefix." 
Because of this macro, your models land neatly in `ZOMATO.STAGING` and `ZOMATO.MARTS`.

---

## Chapter 12: dbt Testing, Documentation and Lineage

A pipeline is useless if the data is wrong. dbt allows you to write tests directly in your YAML files.

### Analyzing tests in `_marts.yml`
```yaml
      - name: order_id
        tests: [unique, not_null]
      - name: customer_id
        tests:
          - relationships: { to: ref('dim_customer'), field: customer_id } 
      - name: order_status
        tests:
          - accepted_values: { values: ['Delivered','Cancelled','Refunded'] }
```
**What happens when `dbt test` runs?**
dbt converts these YAML configurations into SQL queries behind the scenes:
- `unique`: It runs a query checking if any `order_id` appears more than once. If it finds duplicates, the test fails.
- `not_null`: Checks for NULL values.
- `relationships`: This is **Referential Integrity**. It checks that every `customer_id` in the orders table actually exists in the `dim_customer` table. 
- `accepted_values`: Ensures the status column doesn't accidentally contain a typo like "Deliverd" instead of "Delivered".

> [!TIP]
> **Interview Perspective:** If asked "How do you ensure data quality?", you can proudly state: *"I implemented constraint testing directly in dbt. We run generic tests for primary key uniqueness and nulls, referential integrity tests across fact and dimension tables, and accepted value tests for categorical columns. If a test fails, the pipeline halts before bad data reaches the BI tools."*


---

# PART 3: AIRFLOW, PYTHON & AI FEATURES

## Chapter 13: Apache Airflow Fundamentals

### What is Airflow and why do we need it?
You have data in AWS. You have Snowflake. You have dbt. You have a Python script for AI. But how do you ensure that:
1. The data loads from AWS *before* dbt runs?
2. dbt runs the staging models *before* the mart models?
3. The AI script runs *after* the raw reviews are loaded?

You need an **Orchestrator**. Airflow is the industry-standard tool for scheduling and monitoring complex workflows. 

### Airflow Architecture (Briefly)
- **Scheduler:** The daemon that watches your code and decides when a task needs to run.
- **Worker:** The machine that actually executes the code.
- **DAG (Directed Acyclic Graph):** A Python file that defines a sequence of tasks. "Directed" means it flows in one direction. "Acyclic" means it doesn't loop back on itself.
- **Operator:** A template for a specific type of work (e.g., `BashOperator` runs bash commands, `SQLExecuteQueryOperator` runs SQL).
- **Task:** An instance of an Operator.

---

## Chapter 14: Airflow DAGs in My Project

Let's analyze your actual Airflow code: `airflow/dags/zomato_batch.py`.

### 1. The DAG Definition
```python
with DAG(
    dag_id="zomato_batch",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
) as dag:
```
- `dag_id`: The unique name of the pipeline.
- `schedule="@daily"`: Tells the Scheduler to run this pipeline once every 24 hours.
- `catchup=False`: If you pause the pipeline for a week and turn it back on, `catchup=False` tells Airflow *not* to run 7 times simultaneously to "catch up" on missed days. It will just run once for today.

### 2. Task 1: Loading Raw Data
```python
    reload_raw = SQLExecuteQueryOperator(
        task_id="reload_raw", conn_id="snowflake_default",
        sql=COPY_RAW, split_statements=True, autocommit=True,
    )
```
- **Action:** This uses an Airflow connection (`conn_id`) to connect to Snowflake. It executes the `COPY_RAW` SQL array (which contains the `COPY INTO` commands we discussed in Chapter 5).
- **Output:** Raw CSVs from S3 are loaded into `ZOMATO.RAW`.

### 3. Task 2: Core dbt Transformations
```python
    dbt_build_core = BashOperator(
        task_id="dbt_build_core",
        bash_command=f"{DBT} build --exclude tag:ai --project-dir {DBT_PROJECT} --profiles-dir {DBT_PROJECT}",
    )
```
- **Action:** Runs a bash command inside the Airflow worker to trigger dbt. 
- **Important Detail:** `--exclude tag:ai`. You specifically tell dbt *not* to run the AI-related models yet, because the AI Python script hasn't run!
- **Output:** Staging and Mart tables are built in Snowflake.

### 4. Task 3: AI Enrichment (Python)
```python
    enrich_reviews = BashOperator(
        task_id="enrich_reviews",
        bash_command=f"python /opt/airflow/ai/enrich_reviews.py",
    )
```
- **Action:** Runs your Python script to ping the Gemini API and classify reviews.
- **Output:** Inserts enriched rows into `ZOMATO.AI.REVIEW_ENRICHED`.

### 5. Task 4: AI dbt Models
```python
    dbt_build_ai = BashOperator(
        task_id = "dbt_build_ai",
        bash_command=f"{DBT} build --select tag:ai ..."
    )
```
- **Action:** Now that the Python script has populated the AI schema, dbt runs *only* the models tagged with `ai` (like `mart_review_insights`).

### 6. The Dependency Graph
```python
    reload_raw >> dbt_build_core >> enrich_reviews >> dbt_build_ai
```
- **Action:** The bitshift operators (`>>`) define the order. If `dbt_build_core` fails, Airflow will halt the pipeline and `enrich_reviews` will *never* run. This prevents cascading errors.

---

## Chapter 15: Python Used in the Pipeline

Your project relies on Python not just for Airflow, but for interacting with Large Language Models (LLMs). Let's deconstruct your AI scripts.

### Script 1: `enrich_reviews.py` (The Batch Enrichment Process)
**Purpose:** Reads new, unclassified reviews from Snowflake, asks the Gemini LLM to analyze them, and writes the results back to Snowflake.

**How it works (Line by Line logic):**
1. **Connection:** Uses `snowflake.connector` to authenticate using `.env` variables.
2. **Fetch Data:**
   ```sql
   SELECT REVIEW_ID, COMMENT FROM ZOMATO.RAW.REVIEWS
   WHERE REVIEW_ID NOT IN (SELECT REVIEW_ID FROM ZOMATO.AI.REVIEW_ENRICHED)
   ```
   *Why this is smart:* This is an **incremental pattern**. It only fetches reviews that haven't been processed yet, saving you API costs.
3. **The LLM Call:** It sends a structured prompt to `gemini-3.7-flash` asking it to return a JSON string with Sentiment, Topic, and Key Issue.
4. **Save Data:** Uses `cursor.executemany` to bulk insert the results back into `ZOMATO.AI.REVIEW_ENRICHED`.

### Script 2: `rag_chat.py` (Vector Search)
**Purpose:** A Streamlit app that lets you search reviews using natural language (e.g., "What do people say about delivery times?").

**How it works:**
1. **Embeddings:** Text strings (reviews) are converted into lists of numbers (vectors) using `SentenceTransformer`. Words with similar meanings have vectors that point in similar directions.
2. **Cosine Similarity:** When a user asks a question, the script converts the question into a vector. It then calculates the "angle" (cosine similarity) between the question vector and every review vector. The closest vectors are the most relevant reviews!
3. **RAG (Retrieval-Augmented Generation):** It takes the top 5 most relevant reviews, injects them into a prompt, and asks Gemini: *"Answer the user's question ONLY using these 5 reviews."*

### Script 3: `text_to_sql.py` (Text-to-SQL)
**Purpose:** Allows business users to ask a question, uses Gemini to write the Snowflake SQL, executes it, and charts the result.

**Crucial Security Concept in your code:**
```python
FORBIDDEN_WORDS = ['drop', 'delete', 'truncate', 'alter', 'update', 'insert']
...
if word in lowered: return False
```
*Why this exists:* This prevents **Prompt Injection / SQL Injection**. If a user types "Drop all tables", the LLM might actually generate `DROP TABLE fct_orders`. Your `is_safe()` function acts as a firewall before the query hits Snowflake.

---

## Chapter 16: What Happens When the Whole Pipeline Runs?

Let's tie it all together chronologically. It's 2:00 AM, and Airflow triggers the daily run:

1. **Extraction:** The `reload_raw` task triggers. Snowflake wakes up and securely reaches into AWS S3. It parallel-loads the new CSV files (Orders, Reviews, Users, etc.) into the `RAW` schema.
2. **Transformation (Core):** `dbt_build_core` runs.
   - The `stg_orders` view dynamically applies RegEx to clean city names.
   - The `fct_orders` table merges in *only* the new orders from the last 24 hours.
   - The `mart_daily_city_revenue` table is recreated, aggregating GMV by city.
3. **AI Processing:** `enrich_reviews` triggers. Python queries Snowflake for new reviews, asks the Gemini API to label them as Positive/Negative, and inserts the JSON responses back into the `AI` schema.
4. **Transformation (AI):** `dbt_build_ai` runs. dbt takes the new data in the `AI` schema and builds a final `mart_review_insights` table joining the sentiment data with the restaurant dimensional data.
5. **Consumption:** The next morning, a business user opens the `text_to_sql.py` Streamlit app and asks, "Which city has the worst delivery times?". The app queries the newly updated `MARTS` schema and displays the chart. 

The pipeline completes successfully. No human intervention was required!


---

# PART 4: SYSTEM DESIGN AND ARCHITECTURE

## Chapter 17: Architecture Deep Dive

Your current pipeline is functional, but how does it hold up under extreme pressure? Let's analyze the architectural choices and discuss how to make this pipeline "Production-Ready".

### Why this architecture works well
- **Separation of Concerns:** Airflow handles scheduling, Snowflake handles compute, dbt handles logic, and S3 handles storage. If the LLM API goes down, the core sales reporting (dbt models) still runs perfectly. 
- **Modularity:** By using dbt layers (Staging -> Marts), if Zomato changes its app and the raw `city` column is suddenly called `location`, you only change the regex in `stg_orders`. The downstream `mart_daily_city_revenue` doesn't need to change at all.

### What happens if things go wrong? (Failure Handling)
- **AWS Upload Fails:** The pipeline will fail at the `reload_raw` task. Data won't update for that day.
- **Duplicate Data arrives in S3:** Since `fct_orders` uses `incremental_strategy='merge'` on `order_id`, it will gracefully overwrite the old record with the new one. This ensures **Idempotency** (running the pipeline twice yields the exact same result as running it once).
- **dbt model fails:** Airflow will halt. The `enrich_reviews` script won't run. You will receive an alert, fix the SQL, and restart Airflow from the failed task.

### Production-Level Improvements
1. **Event-Driven vs Batch:** Right now, Airflow runs on a timer. In production, you might want an **Event-Driven** architecture. When a file lands in S3, AWS sends an event (Lambda/SQS) that triggers Airflow immediately (or use Snowflake Snowpipe for continuous loading).
2. **Data Quality Circuit Breakers:** Currently, dbt tests run during/after the build. In a strict production environment, you should run `dbt test` *before* merging into the production MARTS schema. 
3. **CI/CD:** Add GitHub Actions. When you modify `stg_orders.sql`, it should automatically deploy to a testing schema, run tests, and only merge to main if it passes.

---

## Chapter 18: How to Generalize This Project

You can apply this exact architecture to almost any business problem. Here is the blueprint:

### The Reusable Blueprint
1. **Business Problem:** What do the executives want to know? (e.g., E-commerce churn, Hospital patient wait times).
2. **Data Sources:** Where is the data? (Postgres DB, API, logs).
3. **Storage (Data Lake):** Dump raw files into S3/GCS/Azure Blob.
4. **Warehouse (Snowflake):** Create an External Stage. `COPY INTO` the raw data.
5. **Transformation (dbt):**
   - *Staging:* Rename columns, cast types.
   - *Marts:* Join tables, aggregate metrics requested in Step 1.
6. **Orchestration (Airflow):** Set up a DAG: Load -> Transform -> Test -> Report.
7. **AI (Optional):** Use a Python script to hit an LLM API to enrich unstructured text (like customer support tickets or medical notes).

### Example: E-Commerce (e.g., Amazon)
- **Source:** User clickstreams, product catalog, payment gateways.
- **Staging:** `stg_clicks`, `stg_payments`.
- **Marts:** `fct_page_views`, `mart_daily_cart_abandonment`.
- **AI Use Case:** Use the LLM to write SEO-optimized product descriptions based on the raw manufacturer specs.

---

## Chapter 19: Project-Based Interview Preparation

This is how you prove you actually understand the project.

### Beginner Questions
**Q: What is the difference between a Data Warehouse and a Database?**
- *Strong Answer:* "A standard database (OLTP) is optimized for quick, single-row writes (like saving a customer's order). A data warehouse (OLAP) like Snowflake is optimized for reading millions of rows at once for analytics (like calculating total yearly revenue)."

**Q: Why use dbt instead of just writing SQL in Snowflake?**
- *Strong Answer:* "dbt brings software engineering practices to SQL. It allows us to version control our logic, write modular queries using Jinja templating, and most importantly, it automatically builds our dependency graph and manages the table creation (DDL) for us."

### Intermediate Questions
**Q: How does Snowflake securely access your AWS S3 bucket?**
- *Strong Answer:* "We don't hardcode AWS credentials. We use a Snowflake Storage Integration mapped to an AWS IAM Role. Snowflake acts as a trusted entity, and we create an External Stage in Snowflake that points to the bucket."

**Q: Explain how you handle incremental data loading in this project.**
- *Strong Answer:* "In dbt, I set the `fct_orders` model materialization to `incremental` with a `merge` strategy on the `order_id` key. This means dbt only processes new records since the last run. If an `order_id` already exists, it updates it; if it's new, it inserts it. This is much faster and cheaper than rebuilding the table from scratch daily."

### Advanced / Scenario Questions
**Q: What happens if the upstream software engineers rename the `restaurant_city` column to `location` in the source database?**
- *Strong Answer:* "The pipeline would fail at the dbt staging layer. However, because of our architecture, the fix is trivial. I only need to update the `stg_orders` model to alias `location as restaurant_city`. Because the Mart layer only reads from the Staging layer, downstream models like `mart_daily_city_revenue` won't break at all."

**Q: How would you optimize Snowflake costs if this pipeline scaled to process terabytes of data?**
- *Strong Answer:* "First, I would ensure all heavy fact tables are incremental. Second, I would optimize my Airflow scheduling—perhaps batching runs to ensure the Snowflake Virtual Warehouse isn't constantly waking up and suspending. Finally, I'd scale up the warehouse size (e.g., Small to Large) for the heavy `COPY INTO` task so it finishes faster, then scale it back down for the lighter transformations."

---

## Chapter 20: Syntax Mastery

Don't memorize code; understand what it's telling the computer to do.

### SQL / dbt Syntax
- `{{ ref('stg_orders') }}`
  - *Meaning:* A Jinja function in dbt. It dynamically replaces itself with the correct database/schema path during execution.
  - *Where it appears:* `fct_orders.sql`.
- `incremental_strategy='merge'`
  - *Meaning:* A dbt configuration. It tells Snowflake to use a SQL `MERGE` statement (UPSERT) instead of a simple `INSERT`.
- `count_if(order_status='Cancelled')`
  - *Meaning:* Snowflake SQL. Counts the row only if the condition is true. Cleaner than `SUM(CASE WHEN...)`.

### Python / AI Syntax
- `genai.Client(api_key=os.getenv("GEMINI_API_KEY"))`
  - *Meaning:* Instantiates the connection to Google's LLM. `os.getenv` retrieves the API key securely from a `.env` file so it's not hardcoded in the script.
- `np.dot(vec_a, vec_b) / (np.linalg.norm(vec_a) * np.linalg.norm(vec_b))`
  - *Meaning:* The mathematical formula for Cosine Similarity. It measures the cosine of the angle between two vectors. An angle of 0 (cosine = 1) means they are perfectly similar.
  - *Where it appears:* `rag_chat.py` to find the most relevant reviews.

### Airflow Syntax
- `schedule="@daily"`
  - *Meaning:* Cron-like preset. Tells Airflow to run at midnight every day.
- `reload_raw >> dbt_build_core`
  - *Meaning:* Python bitshift operator overloaded by Airflow. It means `reload_raw` must succeed before `dbt_build_core` can start.


---

# PART 5: FINAL REVISION

## Chapter 21: One-Page Architecture Summary

**The Zomato AI Data Engineering Pipeline** is an automated, daily batch ELT process. 
Raw operational data (CSVs) representing orders, users, and reviews are dropped into a cloud data lake (AWS S3). Apache Airflow orchestrates the workflow by first triggering Snowflake to ingest this data into a `RAW` schema via an External Stage. 
Next, dbt (Data Build Tool) executes modular, tested SQL to transform this raw data into a clean `STAGING` layer, and then aggregates it into business-ready fact and dimension tables in the `MARTS` schema. 
Finally, a Python script queries the raw customer reviews, passes them to the Gemini LLM for sentiment and topic classification, and writes the results back to Snowflake. The enriched data powers Streamlit applications, enabling end-users to query the database using natural language (Text-to-SQL) and semantic search (RAG).

---

## Chapter 22: Technology Cheat Sheet

| Technology | What it does | Why it is used | Where it appears in the project | Key Concepts |
| ---------- | ------------ | -------------- | ------------------------------- | ------------ |
| **AWS S3** | Cloud Object Storage | Cheap, infinite storage for raw data files before loading into a warehouse. | (Implied) The source of the `.csv` files loaded by Airflow. | Buckets, Objects, Keys, IAM Roles. |
| **Snowflake** | Cloud Data Warehouse | Provides massive parallel compute to process analytical queries quickly. | `conn_id="snowflake_default"` in Airflow; the destination for all dbt models. | Storage/Compute separation, Virtual Warehouses, Stages, COPY INTO. |
| **dbt** | Data Transformation Tool | Version controls SQL, manages dependencies, and automates DDL (Create Table/View). | `zomato/` directory (models, macros, yml files). | Materializations, `ref()`, Jinja templating, Generic Tests. |
| **Airflow** | Workflow Orchestrator | Schedules tasks and manages dependencies so jobs run in the correct order. | `airflow/dags/zomato_batch.py` | DAG, Scheduler, Operator, Task, Dependency Graph (`>>`). |
| **Python** | General Purpose Language | Connects systems together (Snowflake + LLMs) and builds UIs. | `ai/enrich_reviews.py`, `ai/text_to_sql.py` | APIs, Pandas DataFrames, Streamlit. |
| **Gemini LLM**| Artificial Intelligence | Processes unstructured text that traditional SQL cannot analyze. | Called inside the Python scripts. | Prompt Engineering, Sentiment Analysis, RAG, Text-to-SQL. |

---

## Chapter 23: Project Explanation for Interviews

Use these scripts based on how much time you have.

### The 30-Second Elevator Pitch
"I built an end-to-end ELT data pipeline for Zomato using Snowflake, dbt, and Airflow. I orchestrated a daily batch job that ingests raw data from S3, transforms it into an analytical data mart using dbt, and implements data quality testing. I also integrated the Gemini LLM via Python to perform sentiment analysis on customer reviews and built a Streamlit app to allow stakeholders to chat with the database."

### The 2-Minute Explanation
"My Zomato Data Engineering project is a modern data stack implementation designed to handle both structured analytics and unstructured AI workloads. 

The architecture is built on Snowflake. I use Apache Airflow as the orchestrator to run a daily batch pipeline. Airflow first triggers a `COPY INTO` command to load raw operational CSVs from an S3-backed external stage into Snowflake. 

Once the data lands, Airflow triggers dbt. I designed a layered dbt architecture: a Staging layer that handles light cleaning and standardizing via SQL and Regex, and a Marts layer containing incrementally loaded fact tables and aggregated dimension tables. I also implemented dbt testing for referential integrity and uniqueness.

The most interesting part is the AI integration. After the core dbt build finishes, Airflow triggers a Python script that queries unclassified reviews from Snowflake, sends them to the Gemini LLM for sentiment and topic extraction, and writes the JSON response back to a Snowflake AI schema. Finally, dbt merges this AI data with our dimensional models, which powers a Streamlit RAG application for business users."

---

## Chapter 24: Knowledge Gap Checklist

Before an interview, check these off. If you can't explain a concept in your own words, revisit the chapter!

### Must Know (Core concepts you *will* be asked about)
- [ ] The difference between ETL and ELT.
- [ ] Why you used Snowflake instead of a traditional database (Storage vs Compute).
- [ ] What dbt `ref()` does and why it's important.
- [ ] The difference between a View and a Table (and when to use which).
- [ ] How an Airflow DAG defines execution order.

### Should Know (Proves you actually wrote the code)
- [ ] How an External Stage and `COPY INTO` command works.
- [ ] Why you used `incremental` materialization on `fct_orders`.
- [ ] How to write a `unique` and `not_null` test in a dbt `.yml` file.
- [ ] How Python connects to Snowflake (using environment variables).
- [ ] What Cosine Similarity is and why it's used in RAG.

### Advanced (Separates Juniors from Mid-Level Engineers)
- [ ] How to handle pipeline failures and prevent cascading errors in Airflow.
- [ ] What prompt injection is and how you prevented it in `text_to_sql.py`.
- [ ] How you would generalize this architecture to a completely different industry.
- [ ] The concept of Idempotency in data pipelines.


---

