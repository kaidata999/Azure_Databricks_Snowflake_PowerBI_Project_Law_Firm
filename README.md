# Law Firm Analytics Data Platform – Azure (ADF + SHIR) · Databricks · Snowflake
 
An end-to-end, **metadata-driven** data platform for a fictional law firm, **Contoso Legal**. It moves operational data from an **on-premises SQL Server** practice-management database to the cloud and builds an analytics layer for billing, utilization and profitability reporting.
 
The project recreates a typical enterprise **cloud migration** pattern: on-prem sources stay as systems of record, while analytics move to Azure, Databricks and Snowflake, loaded in **daily incremental batches**.
 
```
On-prem SQL Server ──SHIR──▶ Azure Data Factory ──▶ ADLS Gen2 (landing, Parquet)
                                                         │
                                                         ▼
                                Databricks (PySpark, Auto Loader, Delta)
                                landing ─▶ raw ─▶ cleaning (SCD1 + SCD2) ─▶ gold
                                                         │
                                                         ▼
                               Snowflake (Streams / Tasks, data marts) ─▶ Power BI
```
 
---
 
## Business Context
 
Law firms bill by time. Lawyers (*timekeepers*) record hours against client *matters*; those hours are priced with a timekeeper's billing rate and invoiced to clients. Typical analytics questions:
 
- **Utilization:** billable hours vs. annual target per timekeeper, office and practice area
- **Realization:** billed amount vs. standard value of recorded time
- **Profitability:** revenue by client, matter and practice area
- **Historical accuracy:** hours attributed to a lawyer's title and office *at the time the work was done*, which requires SCD Type 2
 
---
 
## Source System (OLTP)
 
A SQL Server database (schema `pms`, for practice management system) with 9 normalized tables. Triggers maintain `modified_at` for incremental extraction.
 
| Table | Description | Load type |
|---|---|---|
| `Office` | Firm offices | FULL |
| `PracticeArea` | Practice areas (litigation, corporate, IP …) | FULL |
| `Timekeeper` | Lawyers and paralegals: title, office, practice area, hours target | INCREMENTAL |
| `TimekeeperRate` | Billing rates per timekeeper over time | INCREMENTAL |
| `Client` | Clients | INCREMENTAL |
| `Matter` | Legal matters (cases / engagements) per client | INCREMENTAL |
| `TimeEntry` | Hours recorded against matters | INCREMENTAL |
| `Invoice` | Client invoices | INCREMENTAL |
| `InvoiceLine` | Invoice line items | INCREMENTAL |
 
Synthetic data was generated with a fixed seed (e.g. 2,000 time entries) so results are reproducible.
 
---
 
## Architecture & Implementation
 
### 1. Ingestion – ADF + Self-Hosted Integration Runtime
- **SHIR** installed on the on-prem machine and registered to Azure Data Factory. A least-privilege SQL login (read-only) is used for extraction.
- **Metadata-driven pipeline** driven by the control table `etl.ingestion_control`, which lists table name, load type, watermark column and last watermark:
 
```
Lookup (control table) ─▶ ForEach table
      ├─ Lookup new watermark  (MAX(modified_at))
      ├─ Copy activity         (rows between old and new watermark → Parquet)
      └─ Stored procedure      etl.usp_update_watermark
```
 
- **Parameterized sink dataset** (`folder_path`, `file_name`) writes to `landing/<source_system>/<table>/` in ADLS Gen2 as Parquet.
- FULL tables are reloaded each run; INCREMENTAL tables use a **watermark on `modified_at`**. The watermark only advances after a successful copy, so failed runs are safely retryable.
- Incremental loads were tested end to end: only new or changed rows land in each run.
 
### 2. Raw Layer – Databricks Auto Loader (metadata-driven)
- Config table `config.table_config` drives all tables. Columns: `source_system`, `table_name`, `load_type`, `primary_keys`, `sequence_column`, `file_format`, `custom_transform`, `is_active`.
- One generic function, `ingest_to_raw(cfg)`, uses **Auto Loader (`cloudFiles`)** with a per-table checkpoint and schema location. It runs with `trigger(availableNow=True)` (incremental batch) and writes append-only Delta tables `raw.<source_system>_<table>`.
- Audit columns: `_source_system`, `_source_file`, `_load_date`, `_raw_ingested_at`.
- Adding a new source table means **inserting one config row**, with no new code.
 
### 3. Cleaning Layer – SCD1 current state + SCD2 history *(in progress)*
- **Hybrid design:** generic metadata-driven steps (dedup on primary key + `sequence_column`, type casting, trimming) plus optional table-specific functions referenced by `custom_transform`.
- **SCD1** current-state table for every entity (`cleaning.<table>`) via Delta `MERGE`.
- **SCD2** history tables (`cleaning.<table>_history`) only where the business needs history, e.g. `timekeeper_history`:
  - **Tracked columns only:** `Title`, `OfficeID`, `PracticeAreaID`, `AnnualHoursTarget`, `TerminationDate`. Corrections such as a fixed name or email overwrite in SCD1 and do not create false versions.
  - Streaming read of the raw Delta table, then `foreachBatch`:
    1. dedup;
    2. `row_hash` (SHA-256 of tracked columns);
    3. compare with the current version and drop unchanged rows;
    4. derive `effective_from` / `effective_to` / `is_current` with window functions;
    5. `MERGE` to close the old version;
    6. `MERGE` to insert the new version.
  - Composite natural key (`TimekeeperID`, `effective_from`) in cleaning. Hash-based surrogate keys are generated in gold.
 
### 4. Gold, Snowflake & Power BI *(planned)*
- **Gold star schema:** `fact_time_entry`, `fact_invoice_line`, `dim_timekeeper` (SCD2), `dim_client`, `dim_matter`, `dim_practice_area`, `dim_office`, `dim_date`.
- **Snowflake:** gold exports land in ADLS and load through a storage integration + external stage. **Streams + Tasks** run incremental `MERGE` into data marts, followed by source-to-target reconciliation (row counts and amount totals per batch).
- **Power BI:** utilization, realization and profitability dashboards on the Snowflake marts.
 
---
 
## Key Design Decisions
 
| Decision | Reason |
|---|---|
| ADF as the main orchestrator | On-prem extraction already needs SHIR, which only ADF provides; native Databricks activities |
| Metadata-driven everywhere (ADF control table, Databricks config table) | Onboarding a table is a config change, not a code change |
| Watermark-based incremental extraction | Moves only changed rows; idempotent, retryable batches |
| Auto Loader with `availableNow` | Exactly-once file tracking through checkpoints, without a continuously running cluster |
| Append-only raw layer | Full replayable history; cleaning can be rebuilt at any time |
| SCD1 + separate SCD2 history table | Latest values for every column, plus true business history for tracked attributes only |
| Track selected columns, not all | Avoids version explosion, separates corrections from real changes, and keeps less personal data history |
| Daily batch, not "real time" | Matches the reporting need (day-level latency) and keeps cost low |
 
---
 
## Repository Structure
 
```
lawfirm-data-platform/
├── sql_server/
│   ├── 01_create_source_tables.sql      # 9 OLTP tables + modified_at triggers
│   ├── 02_seed_dummy_data.sql
│   └── 03_etl_control.sql               # etl.ingestion_control + usp_update_watermark
├── adf/
│   ├── pipeline/                        # metadata-driven ingestion pipeline (JSON)
│   ├── dataset/                         # parameterized source / sink datasets
│   └── linkedService/                   # SHIR SQL Server + ADLS (no secrets)
├── databricks/
│   ├── 00_setup_catalog_volumes.sql
│   ├── 01_config_table_config.sql
│   ├── 02_raw_autoloader.py             # ingest_to_raw(cfg)
│   ├── 03_cleaning_scd1.py
│   └── 04_cleaning_scd2_timekeeper.py
└── README.md
```
 
---
 
## Cost Control
 
- Azure pay-as-you-go account with a **budget alert**; all resources in one resource group so they can be deleted together.
- Databricks notebooks developed on a low-cost serverless workspace, followed by a short end-to-end run on Azure Databricks.
- Snowflake X-Small warehouse with 60-second auto-suspend; Tasks suspended after testing.
- ADF schedule trigger created but kept **stopped** outside test runs.
 
---
 
## Roadmap / Future Enhancements
 
- [ ] Finish cleaning layer: generalize SCD1 / SCD2 into the metadata-driven function (`scd_type`, `tracked_columns` config columns)
- [ ] SCD2 test cases: promotion (Title change → new version), email-only change (no new version), trailing-space values (no false versions after cleaning)
- [ ] Gold star schema with hash-based surrogate keys and point-in-time joins to `dim_timekeeper`
- [ ] ADF → Databricks Job activity so one pipeline runs ingestion and transformation per batch
- [ ] Snowflake load with Streams / Tasks, data marts and reconciliation
- [ ] Power BI dashboards (utilization, realization, profitability)
- [ ] Skip empty incremental files: add an **If Condition** after the new-watermark Lookup so Copy runs only when there are new rows (today, zero-row increments produce schema-only Parquet files)
- [ ] Error handling and audit table, **Logic App** email alerts on pipeline failure
- [ ] **Azure Key Vault** for credentials and **Git integration** for ADF and Databricks
- [ ] Tumbling window trigger for windowed, backfillable runs
 
---
 
## Tech Stack
 
`SQL Server` · `Azure Data Factory` · `Self-Hosted Integration Runtime` · `ADLS Gen2` · `Azure Databricks` · `PySpark` · `Auto Loader` · `Delta Lake` · `Unity Catalog` · `Snowflake` · `Power BI`
 
> **Note:** Contoso Legal is a fictional company, and all data is synthetic.
 
