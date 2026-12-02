"""
Batch day builder: transactions CSV(s) + customers/accounts masters + manifest.

Pure Python (stdlib only) so the same code runs in Streamlit and in
Databricks notebook 00.

Same processing_date + same settings -> byte-identical files
(transaction_ids are drawn from the seeded RNG, not uuid4()).
"""

import csv
import io
import json
import random
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone

from . import pools
from .config import BATCH_RATE_KEYS, validate_batch
from .masters import ACCOUNT_COLUMNS, CUSTOMER_COLUMNS, snapshot

TXN_COLUMNS = ["transaction_id", "customer_id", "account_id", "merchant_id", "merchant_name",
               "transaction_timestamp", "txn_amount", "currency", "transaction_type",
               "processing_date", "source_sequence"]

QUARANTINE_CATEGORIES = ["null_customer", "null_account", "negative_amount",
                         "invalid_type", "bad_timestamp", "amount_as_text"]
FIXABLE_CATEGORIES = ["lowercase_type", "whitespace_id"]
VALID_CATEGORIES = ["clean", "late"]          # duplicates are copied from these


@dataclass
class DayOutput:
    processing_date: date
    transaction_files: list            # [(relative_path, csv_text)]
    customers_file: tuple              # (relative_path, csv_text)
    accounts_file: tuple
    manifest_file: tuple               # (relative_path, json_text)
    manifest: dict
    preview_transactions: list = field(default_factory=list)
    master_changes: dict = field(default_factory=dict)

    def files_in_upload_order(self) -> list:
        """manifest -> customers -> accounts -> transactions (last, so an event
        trigger on transactions/ always finds the masters already landed)."""
        return [self.manifest_file, self.customers_file, self.accounts_file, *self.transaction_files]

    def dataset_folders(self) -> dict:
        d = self.processing_date.isoformat()
        return {
            "manifest": f"_manifests/dt={d}/",
            "customers": f"customers/dt={d}/",
            "accounts": f"accounts/dt={d}/",
            "transactions": f"transactions/dt={d}/",
        }


def _fmt(d: date) -> str:
    return d.strftime("%Y_%m_%d")


def _pick_category(rng: random.Random, rates: dict) -> str:
    u = rng.random()
    acc = 0.0
    for key in BATCH_RATE_KEYS:
        acc += rates[key]
        if u < acc:
            return key
    return "clean"


def _iso(ts: datetime) -> str:
    return ts.isoformat()


def _build_row(rng: random.Random, d: date, category: str, cfg: dict, seq: int) -> tuple:
    hk = cfg["hot_key"]
    account_id, customer_id, is_hot = pools.pick_account(rng, hk["customer_id"], hk["rate"])
    merchant_id, merchant_name = pools.pick_merchant(rng)
    day_start = datetime(d.year, d.month, d.day, tzinfo=timezone.utc)
    ts = day_start + timedelta(seconds=rng.randint(0, 86399))
    amount = round(rng.uniform(10, 2500), 2)
    txn_type = rng.choice(pools.TRANSACTION_TYPES)
    ts_text = _iso(ts)

    if category == "null_customer":
        customer_id = None
    elif category == "null_account":
        account_id = None
    elif category == "negative_amount":
        amount = -amount
    elif category == "late":
        ts_text = _iso(ts - timedelta(days=rng.randint(1, 3)))
    elif category == "orphan_account":
        account_id = rng.choice(pools.ORPHAN_ACCOUNTS)
    elif category == "lowercase_type":
        txn_type = txn_type.lower()
    elif category == "whitespace_id":
        customer_id = f"  {customer_id} "
    elif category == "invalid_type":
        txn_type = rng.choice(pools.INVALID_TRANSACTION_TYPES)
    elif category == "bad_timestamp":
        ts_text = ts.strftime("%d/%m/%Y %H:%M:%S")
    elif category == "amount_as_text":
        amount = f"{rng.uniform(1000, 2500):,.2f}"       # always has a comma -> not a double

    row = {
        "transaction_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
        "customer_id": customer_id,
        "account_id": account_id,
        "merchant_id": merchant_id,
        "merchant_name": merchant_name,
        "transaction_timestamp": ts_text,
        "txn_amount": amount,
        "currency": pools.CURRENCY,
        "transaction_type": txn_type,
        "processing_date": d.isoformat(),
        "source_sequence": seq,
    }
    if cfg["new_column"]:
        row["channel"] = rng.choice(pools.CHANNELS)
    keeps_account = category not in ("null_account", "orphan_account")
    return row, (is_hot and keeps_account)


def _to_csv(columns: list, rows: list) -> str:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=columns, lineterminator="\n", extrasaction="ignore")
    writer.writeheader()
    writer.writerows(rows)          # None -> empty string (same as Spark writes null)
    return buf.getvalue()


def _corrupt_line(rng: random.Random) -> str:
    """Truncated line: only 3 of 11 columns."""
    acc = rng.choice(pools.ACCOUNTS)
    return f"{uuid.UUID(int=rng.getrandbits(128), version=4)},{pools.ACCOUNT_OWNER[acc]},{acc}"


def build_day(processing_date: date, batch_cfg: dict, preset_name: str = None) -> DayOutput:
    cfg = validate_batch(batch_cfg)
    d = processing_date
    rng = random.Random(f"txn-{cfg['seed']}-{d.isoformat()}")
    n = cfg["row_count"] if cfg["file_mode"] == "normal" else 0

    # 1) base rows, one exclusive category each
    rows, categories = [], []
    counts = {k: 0 for k in ["clean", *BATCH_RATE_KEYS]}
    hot_rows = 0
    for i in range(n):
        cat = _pick_category(rng, cfg["rates"])
        row, is_hot = _build_row(rng, d, cat, cfg, seq=i + 1)
        rows.append(row)
        categories.append(cat)
        counts[cat] += 1
        hot_rows += int(is_hot)

    # 2) duplicates = exact copies of valid rows (clean / late)
    valid_idx = [i for i, c in enumerate(categories) if c in VALID_CATEGORIES]
    dup_count = min(int(n * cfg["duplicate_rate"]), len(valid_idx))
    dup_rows = [dict(rows[i]) for i in rng.sample(valid_idx, dup_count)] if dup_count else []
    all_rows = rows + dup_rows
    rng.shuffle(all_rows)

    # 3) CSV files (small-files issue = split into N parts)
    columns = TXN_COLUMNS + (["channel"] if cfg["new_column"] else [])
    folder = f"transactions/dt={d.isoformat()}/"
    transaction_files = []
    corrupt_written = 0
    if cfg["file_mode"] != "missing":
        num_files = cfg["num_files"] if all_rows else 1
        chunks = [all_rows[i::num_files] for i in range(num_files)]
        texts = [_to_csv(columns, chunk) for chunk in chunks]
        if cfg["file_mode"] == "normal" and cfg["corrupt_lines"]:
            split = [t.rstrip("\n").split("\n") for t in texts]
            for _ in range(cfg["corrupt_lines"]):
                lines = split[rng.randrange(len(split))]
                lines.insert(rng.randint(1, len(lines)), _corrupt_line(rng))   # never before the header
                corrupt_written += 1
            texts = ["\n".join(lines) + "\n" for lines in split]
        for i, text in enumerate(texts):
            name = (f"transactions_{_fmt(d)}.csv" if num_files == 1
                    else f"transactions_{_fmt(d)}_part_{i + 1:04d}.csv")
            transaction_files.append((folder + name, text))

    # 4) masters (full snapshot, SCD2 changes replayed by date)
    cust_rows, acct_rows, changes = snapshot(d)
    customers_file = (f"customers/dt={d.isoformat()}/customers_{_fmt(d)}.csv", _to_csv(CUSTOMER_COLUMNS, cust_rows))
    accounts_file = (f"accounts/dt={d.isoformat()}/accounts_{_fmt(d)}.csv", _to_csv(ACCOUNT_COLUMNS, acct_rows))

    # 5) ground-truth manifest
    quarantine = sum(counts[k] for k in QUARANTINE_CATEGORIES)
    valid_unique = sum(counts[k] for k in VALID_CATEGORIES + FIXABLE_CATEGORIES + ["orphan_account"])
    manifest = {
        "processing_date": d.isoformat(),
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "preset": preset_name,
        "settings": cfg,
        "files": {
            "transactions": [p for p, _ in transaction_files],
            "customers": customers_file[0],
            "accounts": accounts_file[0],
        },
        "counts": {
            "base_rows": n,
            "duplicate_rows": dup_count,
            "data_rows_written": len(all_rows),
            "corrupt_lines": corrupt_written,
            "hot_key_rows": hot_rows,
            "transaction_files": len(transaction_files),
            **{f"category_{k}": v for k, v in counts.items()},
            "customers_rows": len(cust_rows),
            "accounts_rows": len(acct_rows),
            "customers_changed_today": len(changes["customers"]),
            "accounts_changed_today": len(changes["accounts"]),
        },
        "expected": {
            "bronze_data_rows": len(all_rows) + corrupt_written,
            "silver_quarantine": quarantine,
            "silver_quarantine_if_no_standardise": quarantine + sum(counts[k] for k in FIXABLE_CATEGORIES),
            "silver_valid_unique": valid_unique,
            "orphan_rows": counts["orphan_account"],
            "duplicates_removed": dup_count,
            "corrupt_lines_in_bronze": corrupt_written,
        },
        "assumptions": [
            "Each base row carries at most one row-level issue.",
            "Duplicates are exact copies of clean/late rows (same transaction_id).",
            "silver_valid_unique assumes Silver trims ids and upper-cases transaction_type.",
            "Orphan rows pass DQ but get account_key_valid = false.",
            "Corrupt lines (3 of 11 columns) land in Bronze with nulls - Silver needs a txn_amount IS NULL rule.",
        ],
        "master_changes": changes,
    }
    manifest_file = (f"_manifests/dt={d.isoformat()}/manifest.json", json.dumps(manifest, indent=2))

    return DayOutput(
        processing_date=d,
        transaction_files=transaction_files,
        customers_file=customers_file,
        accounts_file=accounts_file,
        manifest_file=manifest_file,
        manifest=manifest,
        preview_transactions=all_rows[:50],
        master_changes=changes,
    )
