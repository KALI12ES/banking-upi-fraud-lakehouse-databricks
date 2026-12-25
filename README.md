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
