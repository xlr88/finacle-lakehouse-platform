# Finacle Source Simulator

A fake upstream **Finacle core-banking system** that feeds both of my data pipelines:

- **Batch** (`finacle_lakehouse`): daily CSVs in ADLS Gen2 → ADF/Databricks → Bronze → Silver → Gold
- **Streaming** (`finacle_rt`): JSON events → Azure Event Hubs → Spark Structured Streaming

The website is a **control panel**. It decides what tomorrow's data looks like (on/off, a preset like
"bad day", individual issue rates) and writes a control file to ADLS. The scheduled Databricks Job runs
notebook 00 at 05:30 IST, which reads that file and generates the data using the **same `datagen` package**.
So the laptop doesn't need to be on at 6 AM.

```
app.py (Streamlit, on the Mac)
 ├─ 🎛️ Control panel ─ writes ─► finacle-raw/_control/simulator_config.json ◄─ reads ─ notebook 00 (05:30 IST job)
 ├─ 📦 Batch          ─ uploads ─► finacle-raw/{transactions,customers,accounts,_manifests}/dt=YYYY-MM-DD/
 └─ 🌊 Streaming      ─ sends ──► Event Hubs: finacle-transactions   (or a local .jsonl dry run)
datagen/  ← stdlib-only package shared by the website and Databricks
```

## Quick start (Mac)

```bash
cd finacle-source-website
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env          # fill in EVENTHUB_CONNECTION_STRING when you want real streaming
python tests/smoke_test.py    # no Azure needed
az login                      # for ADLS uploads / control file
streamlit run app.py          # opens http://localhost:8501
```

One-time Azure permission: give **your user** the *Storage Blob Data Contributor* role on `finacledataadls`
(Portal → storage account → Access control (IAM)). The website uses `DefaultAzureCredential`, so there are no keys.

## What gets generated

| Output | Columns |
|---|---|
| `transactions/dt=D/transactions_D.csv` (or `_part_NNNN.csv`) | transaction_id, customer_id, account_id, merchant_id, merchant_name, transaction_timestamp, txn_amount, currency, transaction_type, processing_date, source_sequence (+ `channel` on schema drift) |
| `customers/dt=D/customers_D.csv` | customer_id, customer_name, segment, city, kyc_status, processing_date |
| `accounts/dt=D/accounts_D.csv` | account_id, customer_id, account_type, branch_code, account_status, processing_date |
| `_manifests/dt=D/manifest.json` | ground truth: exact count per issue + expected Silver results |
| Event Hubs JSON event | transaction_id, customer_id, account_id, merchant_id, merchant_name, transaction_type, txn_amount, currency, transaction_timestamp |

- **Account → customer is always consistent.** Every account has exactly one owner, and transactions pick the account
  first and then take its owner, so the fact/SCD2 joins work. The only mismatches are the orphans you inject on purpose.
- **Masters change daily** (~2% of customers and accounts), replayed from 2026-01-01 using a date-based seed, so any
  date regenerates identically. This is what the SCD2 dimensions track.
- **Reproducible:** same date + same settings + same seed = byte-identical files (good for backfills).

## Issue lab

**Batch:** duplicates · null customer/account · negative amount · late arrivals (1–3 days) · orphan account ·
lowercase type · whitespace in ids · invalid type · bad timestamp format · amount as text · hot-key skew ·
small files · corrupt lines · header-only / missing file · new column (schema drift) · re-sent file (immutability guard).

**Streaming:** duplicate resends · null customer/account · negative amount · late inside the watermark (1–3 min) ·
late beyond it (15–30 min) · poison messages · hot partition · ×10 traffic spike · fraud scenarios
(high value, rapid burst, merchant flood).

Presets: `clean`, `normal_day` (the original generator's rates), `bad_day`, `chaos`.

## Notebook 00 in Databricks

`databricks/00_synthetic_data_generator.py` replaces the old generator notebook.

1. Add this repo to the workspace as a **Git folder** (or `%pip install git+<repo-url>`, since `pyproject.toml` packages `datagen`).
2. Run the notebook from the repo's `databricks/` folder. It adds the repo root to `sys.path` (or set the `datagen_path` widget).
3. Widgets: `processing_date` (blank = yesterday IST), `storage_account`, `raw_container`, `ignore_control_file`.
4. Exit JSON: `SUCCESS` with expected counts, or `SKIPPED` when `enabled = false`.

## Follow-ups this creates in the pipelines

- ADF GetMetadata must check the `dt=` **folder**, not one file name (needed for small files).
- With small files, use the 06:00 schedule. The blob event trigger fires once per file.
- Silver: `trim`/`upper`, a `transaction_type IN (...)` rule, a timestamp-parse check, a `txn_amount IS NULL` rule, and an orphan lookup.
- Reconciliation query: compare Silver counts with `_manifests/dt=D/manifest.json` → `expected`.

## Layout

```
app.py                      Streamlit UI
datagen/                    pools · masters · config (presets, control file) · batch · stream
services/                   settings (.env) · adls · eventhub (+ dry-run sink) · local_store · stream_runner
databricks/00_synthetic_data_generator.py
tests/smoke_test.py
```
