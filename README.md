# 🏦 Banking & UPI Fraud Detection Lakehouse (Databricks)

An end-to-end **Medallion Architecture** data engineering project built on **Databricks Free Edition** using **PySpark, SQL, Delta Lake, Auto Loader, and Unity Catalog**.

It simulates a real-world banking/UPI transaction pipeline—complete with intentional data quality defects (duplicates, nulls, negative amounts, late arrivals, and schema drift)—and transforms raw JSON drops into a **Liquid Clustered** Gold fraud-detection mart with automated reconciliation, **SCD Type 2** customer tracking, **PII masking**, and **Job orchestration**.

---

## 🎯 Why This Project?

Most beginner data engineering projects assume clean CSVs and overwrite entire tables. Real banking pipelines deal with messy, evolving, and auditable data. This project demonstrates how to solve five core production problems in a modern Lakehouse:

1. **Schema Drift & Incremental Ingestion:** Safely ingesting new JSON fields without breaking the pipeline using Auto Loader (`cloudFiles`) and `addNewColumns`.
2. **Fault-Tolerant Data Quality:** Isolating bad records into a **dead-letter quarantine table** instead of silently dropping them or failing the job.
3. **Audit-Ready History (SCD Type 2):** Tracking historical changes in customer attributes (`kyc_tier`, `home_city`, `avg_tx_inr`) using hash-based `MERGE INTO` logic.
4. **Fraud & Anomaly Detection at Scale:** Computing rolling 10-minute velocity checks and geo-impossible jumps with Spark/SQL window functions.
5. **Governance & Cost-Aware Storage:** Using **Unity Catalog** Volumes, group-based **PII email masking**, and **Liquid Clustering** (`CLUSTER BY`) on Gold tables.

---

## 🏗️ Architecture

```mermaid
flowchart LR
    subgraph LANDING["1. Landing (Unity Catalog Volume)"]
        A[("Synthetic JSON Batches\n(5,080 txns + 500 cust + 60 merch)")]
    end

    subgraph BRONZE["2. Bronze Layer (Raw)"]
        B["Auto Loader (cloudFiles)\nSchema Evolution + Metadata"]
        B1[("transactions_raw")]
        B2[("customers_raw / merchants_raw")]
    end

    subgraph SILVER["3. Silver Layer (Cleansed & Conformed)"]
        C1["Data Quality Gate"]
        C2[("transactions_quarantine\n(89 bad rows)")]
        C3["ROW_NUMBER() Dedup\n(4,912 clean rows)"]
        C4["SCD Type 2 MERGE INTO\ndim_customers_scd2 (500)"]
    end

    subgraph GOLD["4. Gold Layer (Analytics & Governance)"]
        D1[("fact_transaction_risk\nLiquid Clustered + OPTIMIZE")]
        D2[("pipeline_reconciliation\n(758 flagged alerts)")]
        D3["vw_fraud_alerts_masked\n(PII Email Masking)"]
    end

    A --> B --> B1
    A --> B2
    B1 --> C1
    C1 -->|Invalid / Null / <=0| C2
    C1 -->|Valid| C3
    B2 --> C4
    C3 & C4 & B2 --> D1
    B1 & C2 & C3 & D1 --> D2
    D1 & C4 --> D3
```

---

## 📂 Repository Structure

```text
banking_fraud_lakehouse/
├── 01_setup_and_generate_data.py   # Creates UC catalog/schemas/volumes & messy JSON drops
├── 02_bronze_ingest.py             # Auto Loader streaming (availableNow) into Bronze Delta
├── 03_silver_transform_scd2.py     # Quarantine routing, deduplication & SCD Type 2 MERGE
├── 04_gold_fraud_mart.sql          # Star schema, fraud signals, Liquid Clustering & audit
├── job_definition.json             # Exported Databricks Job DAG (sanitized template)
├── assets/
│   └── pipeline_run_dag.png        # Screenshot of green sequential job run (1m 20s)
├── .gitignore                      # Ignores *.dbjob.json and local artifacts
└── README.md
```

---

## ⚙️ Tech Stack

| Component | Tool / Feature | Purpose |
| :--- | :--- | :--- |
| **Platform** | Databricks Free Edition | Serverless compute & workspace |
| **Governance** | Unity Catalog | Catalog, schemas, managed Volumes & PII masking view |
| **Ingestion** | Auto Loader (`cloudFiles`) | Incremental JSON ingestion with `addNewColumns` & `_metadata.file_path` |
| **Storage** | Delta Lake | ACID tables, `MERGE INTO`, `CLUSTER BY` (Liquid Clustering), `OPTIMIZE` |
| **Processing** | PySpark & Spark SQL | Window deduplication, hash-based SCD Type 2, rolling fraud features |
| **Orchestration** | Databricks Jobs | Sequential 3-task DAG (`bronze` → `silver` → `gold`) |

---

## 🔍 Pipeline Logic & Data Quality Rules

### 1. Synthetic Messy Data (`01_setup_and_generate_data.py`)
Generates **5,000 base transactions + 80 injected duplicates (5,080 total)**, **500 customers**, and **60 merchants** across 5 Indian cities (`Bengaluru`, `Hyderabad`, `Mumbai`, `Delhi`, `Chennai`):
* ~4% high-amount spikes (`4.5x–9.0x` customer average)
* ~3% late-arriving events (shifted `6–36` hours back)
* ~2% schema drift (`device_fingerprint` field added mid-batch)
* ~0.8% negative amounts & ~0.7% null `customer_id` records

### 2. Silver Cleansing & Quarantine (`03_silver_transform_scd2.py`)
* **Quarantine Rule:** Rows with `transaction_id IS NULL`, `customer_id IS NULL`, or `amount_inr <= 0` are routed to `silver.transactions_quarantine` with `_quarantine_reason`.
* **Deduplication:** Keeps the latest record per `transaction_id` using `ROW_NUMBER()` ordered by `event_ts DESC, _ingest_ts DESC`.
* **SCD Type 2:** Uses a `SHA-256` hash across `(kyc_tier, home_city, avg_tx_inr)` to expire changed records (`is_current = false`) and insert new versions idempotently.

### 3. Gold Fraud Detection Rules (`04_gold_fraud_mart.sql`)
Evaluated on `gold.fact_transaction_risk` (Liquid Clustered by `(tx_date, customer_id)`):
* **`HIGH_VELOCITY_SPIKE`:** `amount_inr > 3 × avg_tx_inr` **and** `>= 3` transactions within a rolling **10-minute** window.
* **`GEO_IMPOSSIBLE_JUMP`:** Consecutive transactions in **different cities** within **30 minutes** (`1800` seconds).
* **`HIGH_RISK_MERCHANT_SPIKE`:** `merchant_risk_tier = 'HIGH'` **and** `amount_inr > 2 × avg_tx_inr`.

---

## ✅ Verified Pipeline Results

From the executed end-to-end run (`pipeline_reconciliation` & `banking_fraud_lakehouse_pipeline` Job):

| Metric | Count | Notes |
| :--- | :---: | :--- |
| **Bronze Transactions** (`transactions_raw`) | **5,080** | 5,000 base + 80 injected duplicates |
| **Silver Quarantine** (`transactions_quarantine`) | **89** | Null `customer_id` / non-positive amounts isolated |
| **Silver Clean** (`transactions_clean`) | **4,912** | Deduplicated valid rows (79 duplicate valid rows collapsed) |
| **Customer Dimension** (`dim_customers_scd2`) | **500** | Active (`is_current = true`) profiles |
| **Flagged Fraud Alerts** (`risk_flag <> 'NORMAL'`) | **758** | ~15.4% of clean transactions flagged for review |
| **Orchestrated Job Runtime** | **1m 20s** | Sequential 3-task serverless run (`Succeeded`) |

> ![Pipeline DAG Run](assets/pipeline_run_dag.png)
> *(Upload your green Job run screenshot to `assets/pipeline_run_dag.png`)*

---

## 🚀 How to Run This Project Yourself

### Prerequisites
* A free **Databricks Free Edition** workspace (Unity Catalog & serverless compute enabled).

### Step-by-Step Setup
1. **Clone this repository** into your Databricks workspace as a **Git folder** (or import the 4 notebooks into a folder named `banking_fraud_lakehouse`).
2. **Generate the dataset & Unity Catalog objects:**
   * Run `01_setup_and_generate_data.py`.
   * Creates catalog `banking_fraud_dev`, schemas (`landing`, `bronze`, `silver`, `gold`), volume `raw_drops`, and writes the JSON batches.
3. **Run the pipeline notebooks in order:**
   * `02_bronze_ingest.py` *(auto-creates `checkpoints` volume and runs Auto Loader with `availableNow=True`)*
   * `03_silver_transform_scd2.py`
   * `04_gold_fraud_mart.sql`
4. **Verify counts & governance:**
   ```sql
   SELECT * FROM banking_fraud_dev.gold.pipeline_reconciliation;
   SELECT * FROM banking_fraud_dev.gold.vw_fraud_alerts_masked LIMIT 20;
   ```
5. **Automate with a Databricks Job:**
   * Go to **Jobs & Pipelines → Create Job** and link `02` → `03` → `04` sequentially, **or** recreate it using `job_definition.json` *(replace `<YOUR_EMAIL>` with your Databricks workspace user email before importing)*.

---

## 📝 Notes on Databricks Free Edition
* Uses **Python and SQL only** on serverless compute (no Scala/R or classic clusters).
* `*.dbjob.json` is listed in `.gitignore` because Databricks virtual job files cannot be indexed directly by Git inside a Git folder; the sanitized `job_definition.json` is stored separately for reproducibility.
* Uses **Liquid Clustering (`CLUSTER BY`)** instead of legacy partitioning + `ZORDER BY`.
