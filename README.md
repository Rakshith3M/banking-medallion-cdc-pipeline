# Banking Transaction CDC & Medallion Lakehouse Pipeline

An end-to-end batch data engineering pipeline built with **PySpark** and **Delta Lake**, simulating a banking transaction ingestion, Change Data Capture (CDC) upsert, and real-time velocity fraud alerting workflow across a **Medallion Architecture (Bronze → Silver → Gold)**.

---

## Architecture Overview

```mermaid
flowchart LR
    A[Landing Zone<br/>CSV & JSON Drops] --> B{Bronze Ingestion<br/>Schema & DQ Check}
    B -->|Valid Records| C[(Bronze Delta Table<br/>Partitioned by batch_date)]
    B -->|Corrupt / Null Rows| Q[(Quarantine Delta Table<br/>With Reject Reason)]
    C --> D[Silver CDC Pipeline<br/>Window Dedup + xxhash64]
    D -->|Delta MERGE Upsert| E[(Silver Delta Table<br/>Current State)]
    E --> F[Gold Analytics & Fraud<br/>Broadcast Join + 10m Window]
    G[Customers JSON<br/>Dimension Lookup] -->|Broadcast| F
    F --> H[(Gold Account Summary)]
    F --> I[(Gold Fraud Velocity Alerts)]
```

---

## Key Engineering Highlights

* **Schema Enforcement & Quarantine Pattern (`src/bronze_ingestion.py`):**
  * Enforces explicit `StructType` schemas using `PERMISSIVE` read mode with `_corrupt_record` capture.
  * Routes malformed rows, missing primary keys, and negative transaction amounts into a dedicated **Quarantine Delta table** with explicit `reject_reason` tags—preventing bad records from failing production batch runs.
* **Window Deduplication & `xxhash64` CDC Upserts (`src/silver_cdc_merge.py`):**
  * Uses partition pruning (`filter(batch_date)`) to read only incremental Bronze slices.
  * Deduplicates intra-batch records using `ROW_NUMBER() OVER (PARTITION BY txn_id ORDER BY updated_at DESC)`.
  * Generates deterministic `xxhash64` row hashes to execute **Delta Lake `MERGE`** upserts, updating only records whose attributes actually changed.
* **Broadcast Join & Time-Range Fraud Detection (`src/gold_aggregations.py`):**
  * Eliminates shuffle overhead by broadcasting the customer risk dimension (`F.broadcast()`) onto transaction facts.
  * Detects high-velocity fraud patterns (`3+ transactions totaling > ₹1,00,000 within 10 minutes`) using Spark time-range window functions (`rangeBetween(-600, 0)`).
* **Automated Reconciliation & Unit Testing (`src/utils/reconciliation.py`, `tests/`):**
  * Validates strict row-count parity (`Landing Count == Bronze Valid Count + Quarantine Count`) after every batch run.
  * Includes automated `pytest` unit tests verifying quarantine routing and latest-timestamp deduplication.

---

## Project Structure

```text
banking-medallion-cdc-pipeline/
├── data/
│   └── landing/                 # Sample raw CSV & JSON batch drops
├── src/
│   ├── utils/
│   │   └── reconciliation.py    # Automated source-to-target row audit
│   ├── config.py                # Spark/Delta configuration & StructType schemas
│   ├── generate_sample_data.py  # Generates Day 1 & Day 2 batches + CDC updates
│   ├── bronze_ingestion.py      # Raw ingestion, DQ validation & quarantine routing
│   ├── silver_cdc_merge.py      # Window deduplication, xxhash64 & Delta MERGE
│   └── gold_aggregations.py     # Daily account summary & velocity fraud alerts
├── tests/
│   └── test_transformations.py  # Pytest unit tests for DQ & deduplication logic
├── main.py                      # End-to-end pipeline orchestrator
└── requirements.txt
```

---

## How to Run Locally

### 1. Clone & Install Dependencies
```bash
git clone https://github.com<your-username>/banking-medallion-cdc-pipeline.git
cd banking-medallion-cdc-pipeline
python -m venv venv
# Windows:
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 2. Run End-to-End Pipeline (Day 1 Initial Load + Day 2 CDC Incremental)
```bash
python main.py
```

### 3. Run Unit Tests
```bash
pytest -v
```

---

## Sample Reconciliation Output

```text
============================================================
RECONCILIATION AUDIT REPORT | BATCH: 2026-12-01
============================================================
[PASS] Landing (112) == Bronze Valid (108) + Quarantine (4)
[INFO] Silver Staged (After Dedup) : 103
[INFO] Silver Rows Inserted        : 103
[INFO] Silver Rows Updated (CDC)   : 0
[INFO] Total Silver Table Count    : 103
============================================================

============================================================
RECONCILIATION AUDIT REPORT | BATCH: 2026-12-02
============================================================
[PASS] Landing (45) == Bronze Valid (45) + Quarantine (0)
[INFO] Silver Staged (After Dedup) : 45
[INFO] Silver Rows Inserted        : 30
[INFO] Silver Rows Updated (CDC)   : 15
[INFO] Total Silver Table Count    : 133
============================================================
```
