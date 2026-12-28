# Supply Chain Lakehouse on Azure Databricks

Data pipeline for public material and delivery data, built on Azure Databricks with
PySpark, SQL and Azure Data Lake Storage Gen2. Data flows through a bronze, silver and gold
layer with automated data quality checks, and ends in a Power BI report on delivery performance.

> Status: work in progress

## Data source

[Supply Chain Shipment Pricing Data](https://catalog.data.gov/dataset/supply-chain-shipment-pricing-data)
(USAID SCMS, public). About 10k shipment lines with vendor, material, destination country,
shipment mode, PO / scheduled / actual delivery dates, quantities, weight and freight cost.
The raw file is messy in realistic ways: dates as text, "Weight Captured Separately" in numeric
columns, freight costs that reference other shipments, missing dates.

`data/sample/shipments_sample.csv` is a generated file in the same layout (with the same kinds of
dirty values) used for local runs and tests.

## Architecture

```
 catalog.data.gov ──► ADLS Gen2  landing/shipments/*.csv
                            │
                            ▼
   BRONZE  shipments_raw          raw strings + _source_file, _ingest_ts, _batch_id (append)
                            │
                            ▼   dedupe · cast · clean · derive delay / lead time
   SILVER  shipments              typed, validated lines
           shipments_quarantine   rows failing error rules + names of failed rules
                            │
                            ▼   star schema · KPIs · key & FK checks before publish
   GOLD    fact_shipment, dim_material, dim_vendor, dim_country, dim_date,
           kpi_vendor_monthly, kpi_material_group_monthly
                            │
   OPS     dq_results             every check result, per run (append)
                            │
                            ▼
   Databricks SQL warehouse ──► Power BI report
```

Orchestrated as a Databricks Workflow (`jobs/sc_pipeline_job.json`): bronze → silver → gold → DQ report, daily at 05:00.

## Data quality

Rules are declared in `src/sc_pipeline/quality/rules.py` as Spark SQL expressions:

| Rule | Severity | Effect |
|------|----------|--------|
| shipment id, vendor, country, scheduled date present | error | row goes to quarantine |
| quantity > 0 | error | row goes to quarantine |
| weight / freight captured as number, unit price ≥ 0 | warn | reported only |
| delivery not before PO date, delay within ±365 days | warn | reported only |

On top of that the gold step checks key uniqueness and referential integrity between fact and
dimensions and **does not publish** if any check fails. The silver step fails the run if more than
5 % of rows land in quarantine (configurable in `conf/pipeline.yml`). All results are appended to
`ops/dq_results`, which feeds the DQ page in Power BI.

## Repository layout

```
conf/pipeline.yml        storage account, container, layer paths, DQ thresholds
src/sc_pipeline/
  bronze/ingest.py       CSV → bronze
  silver/transform.py    typing, cleansing, delivery metrics, quarantine
  gold/marts.py          star schema, KPI tables, gold checks
  quality/               rule definitions and check functions
  pipeline.py            CLI entry point
notebooks/               Databricks notebooks (source format), one per layer
sql/gold_views.sql       Unity Catalog tables and reporting views
jobs/                    Databricks Workflow definition
powerbi/                 data model and DAX measures
scripts/                 source download / ADLS upload, sample data generator
tests/                   pytest suite on a local SparkSession
```

## Running locally

Requires Python 3.10–3.12 and Java 17.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
pytest -q

# full run on the sample, writes to ./lakehouse
mkdir -p lakehouse/landing/shipments
PYTHONPATH=src python -m sc_pipeline.pipeline --local --source data/sample/shipments_sample.csv
```

## Running on Azure Databricks

1. Create an ADLS Gen2 account with container `lakehouse`, and a service principal with
   *Storage Blob Data Contributor* on it. Store its id/secret/tenant in Key Vault and link a
   Databricks secret scope `sc-kv`.
2. Load the source file into the landing zone:
   `python scripts/download_source.py --upload --account <storage-account>`
3. Add this repository as a Databricks Git folder, and create the job from `jobs/sc_pipeline_job.json`
   (`databricks jobs create --json @jobs/sc_pipeline_job.json`).
4. Run `sql/gold_views.sql` on a SQL warehouse, then connect Power BI as described in `powerbi/README.md`.

## Roadmap

- Auto Loader (`cloudFiles`) instead of batch CSV reads for incremental ingestion
- `MERGE INTO` upserts in silver instead of full overwrite
- Slowly changing vendor dimension (SCD2)
- Alerting on DQ failures via Teams webhook
