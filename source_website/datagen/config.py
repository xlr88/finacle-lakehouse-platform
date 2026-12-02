"""
Control-file schema, presets and validation.

The website writes this config to finacle-raw/_control/simulator_config.json.
Notebook 00 reads it at 05:30 IST and generates (or skips) accordingly.
"""

import copy
import json
from datetime import datetime, timezone

CONFIG_VERSION = 1
CONTROL_PATH = "_control/simulator_config.json"

# Row-level batch issues. EXCLUSIVE: each row gets at most one of these.
# (key, label, help)
BATCH_RATE_FIELDS = [
    ("null_customer", "Null customer_id", "Blank customer_id -> Silver quarantine (NULL_CUSTOMER_ID)"),
    ("null_account", "Null account_id", "Blank account_id -> Silver quarantine (NULL_ACCOUNT_ID)"),
    ("negative_amount", "Negative amount", "txn_amount < 0 -> Silver quarantine (INVALID_AMOUNT)"),
    ("late", "Late arrival (1-3 days)", "transaction_timestamp 1-3 days before processing_date -> MERGE upsert"),
    ("orphan_account", "Orphan account_id", "Account A9xxx not in the accounts master -> account_key_valid = false"),
    ("lowercase_type", "Lowercase type ('upi')", "Silver upper(trim()) fixes it -> valid"),
    ("whitespace_id", "Whitespace in customer_id", "'  C1001 ' -> Silver trim() fixes it -> valid"),
    ("invalid_type", "Invalid type (CARD/CHQ/WALLET)", "Not in POS/UPI/ATM/NEFT -> quarantine"),
    ("bad_timestamp", "Bad timestamp format", "'12/03/2026 10:05:30' -> parse fails -> quarantine"),
    ("amount_as_text", "Amount as text ('2,345.10')", "Type change -> _rescued_data / quarantine (fail loudly)"),
]
BATCH_RATE_KEYS = [k for k, _, _ in BATCH_RATE_FIELDS]
MAX_EXCLUSIVE_RATE = 0.9
FILE_MODES = ["normal", "header_only", "missing"]


def _batch(rates=None, **overrides) -> dict:
    base = {
        "row_count": 10000,
        "seed": 42,
        "duplicate_rate": 0.0,
        "rates": {k: 0.0 for k in BATCH_RATE_KEYS},
        "hot_key": {"customer_id": "C1001", "rate": 0.0},
        "num_files": 1,
        "corrupt_lines": 0,
        "file_mode": "normal",
        "new_column": False,
    }
    base["rates"].update(rates or {})
    base.update(overrides)
    return base


BATCH_PRESETS = {
    "clean": _batch(),
    "normal_day": _batch(
        rates={"null_customer": 0.02, "null_account": 0.02, "negative_amount": 0.01, "late": 0.05},
        duplicate_rate=0.03,
    ),
    "bad_day": _batch(
        rates={"null_customer": 0.03, "null_account": 0.03, "negative_amount": 0.02, "late": 0.08,
               "orphan_account": 0.01, "lowercase_type": 0.01, "whitespace_id": 0.01,
               "invalid_type": 0.005, "bad_timestamp": 0.005},
        duplicate_rate=0.05, hot_key={"customer_id": "C1001", "rate": 0.20},
        num_files=20, corrupt_lines=5,
    ),
    "chaos": _batch(
        rates={"null_customer": 0.05, "null_account": 0.05, "negative_amount": 0.03, "late": 0.12,
               "orphan_account": 0.03, "lowercase_type": 0.03, "whitespace_id": 0.03,
               "invalid_type": 0.02, "bad_timestamp": 0.02, "amount_as_text": 0.01},
        duplicate_rate=0.08, hot_key={"customer_id": "C1001", "rate": 0.40},
        num_files=100, corrupt_lines=20, new_column=True,
    ),
}

# Streaming issues. EXCLUSIVE per event, except duplicate_rate (a resend on top).
STREAM_RATE_FIELDS = [
    ("null_customer", "Null customer_id", "Quarantine in Silver"),
    ("null_account", "Null account_id", "Quarantine in Silver"),
    ("negative_amount", "Negative amount", "Quarantine in Silver"),
    ("late_within", "Late 1-3 min (inside watermark)", "Kept by the 10-minute watermark"),
    ("late_beyond", "Late 15-30 min (beyond watermark)", "Dropped by the watermark - count to prove it"),
    ("poison", "Poison message (bad JSON)", "from_json fails -> quarantine, raw_payload kept"),
]
STREAM_RATE_KEYS = [k for k, _, _ in STREAM_RATE_FIELDS]


def _stream(rates=None, **overrides) -> dict:
    base = {
        "events_per_sec": 2.0,
        "duplicate_rate": 0.0,
        "rates": {k: 0.0 for k in STREAM_RATE_KEYS},
        "hot_partition": {"customer_id": "C1001", "rate": 0.0},
    }
    base["rates"].update(rates or {})
    base.update(overrides)
    return base


STREAM_PRESETS = {
    "clean": _stream(),
    "normal_day": _stream(
        rates={"null_customer": 0.01, "null_account": 0.01, "negative_amount": 0.01, "late_within": 0.05},
        duplicate_rate=0.03,
    ),
    "bad_day": _stream(
        rates={"null_customer": 0.02, "null_account": 0.02, "negative_amount": 0.02, "late_within": 0.08,
               "late_beyond": 0.02, "poison": 0.01},
        duplicate_rate=0.05, hot_partition={"customer_id": "C1001", "rate": 0.30},
    ),
    "chaos": _stream(
        rates={"null_customer": 0.04, "null_account": 0.04, "negative_amount": 0.03, "late_within": 0.12,
               "late_beyond": 0.05, "poison": 0.03},
        duplicate_rate=0.08, hot_partition={"customer_id": "C1001", "rate": 0.60}, events_per_sec=5.0,
    ),
}


def batch_preset(name: str) -> dict:
    return copy.deepcopy(BATCH_PRESETS[name])


def stream_preset(name: str) -> dict:
    return copy.deepcopy(STREAM_PRESETS[name])


def matching_preset(batch_cfg: dict) -> str:
    """Name of the preset these settings equal, else 'custom'."""
    for name, preset in BATCH_PRESETS.items():
        comparable = {k: v for k, v in batch_cfg.items() if k != "seed"}
        if comparable == {k: v for k, v in preset.items() if k != "seed"}:
            return name
    return "custom"


def default_config(preset: str = "normal_day") -> dict:
    return {
        "version": CONFIG_VERSION,
        "enabled": True,
        "preset": preset,
        "updated_at": None,
        "batch": batch_preset(preset),
    }


def _clamp(x, lo, hi):
    return max(lo, min(hi, x))


def validate_batch(batch: dict) -> dict:
    """Fill missing keys from 'clean', coerce types, clamp ranges. Raises ValueError on bad input."""
    out = batch_preset("clean")
    batch = batch or {}
    out["row_count"] = int(batch.get("row_count", out["row_count"]))
    if out["row_count"] < 0 or out["row_count"] > 2_000_000:
        raise ValueError("row_count must be between 0 and 2,000,000")
    seed = batch.get("seed", out["seed"])
    out["seed"] = int(seed) if seed is not None else 42
    out["duplicate_rate"] = _clamp(float(batch.get("duplicate_rate", 0.0)), 0.0, 1.0)
    for k in BATCH_RATE_KEYS:
        out["rates"][k] = _clamp(float((batch.get("rates") or {}).get(k, 0.0)), 0.0, 1.0)
    if sum(out["rates"].values()) > MAX_EXCLUSIVE_RATE:
        raise ValueError(f"Row-level issue rates add up to more than {MAX_EXCLUSIVE_RATE:.0%}")
    hk = batch.get("hot_key") or {}
    out["hot_key"] = {"customer_id": hk.get("customer_id", "C1001"),
                      "rate": _clamp(float(hk.get("rate", 0.0)), 0.0, 1.0)}
    out["num_files"] = int(_clamp(int(batch.get("num_files", 1)), 1, 500))
    out["corrupt_lines"] = int(_clamp(int(batch.get("corrupt_lines", 0)), 0, 10_000))
    mode = batch.get("file_mode", "normal")
    if mode not in FILE_MODES:
        raise ValueError(f"file_mode must be one of {FILE_MODES}")
    out["file_mode"] = mode
    out["new_column"] = bool(batch.get("new_column", False))
    return out


def validate_config(cfg: dict) -> dict:
    cfg = cfg or {}
    out = {
        "version": CONFIG_VERSION,
        "enabled": bool(cfg.get("enabled", True)),
        "batch": validate_batch(cfg.get("batch")),
        "updated_at": cfg.get("updated_at"),
    }
    out["preset"] = matching_preset(out["batch"])
    return out


def validate_stream(stream: dict) -> dict:
    out = stream_preset("clean")
    stream = stream or {}
    out["events_per_sec"] = _clamp(float(stream.get("events_per_sec", 2.0)), 0.1, 100.0)
    out["duplicate_rate"] = _clamp(float(stream.get("duplicate_rate", 0.0)), 0.0, 1.0)
    for k in STREAM_RATE_KEYS:
        out["rates"][k] = _clamp(float((stream.get("rates") or {}).get(k, 0.0)), 0.0, 1.0)
    if sum(out["rates"].values()) > MAX_EXCLUSIVE_RATE:
        raise ValueError(f"Streaming issue rates add up to more than {MAX_EXCLUSIVE_RATE:.0%}")
    hp = stream.get("hot_partition") or {}
    out["hot_partition"] = {"customer_id": hp.get("customer_id", "C1001"),
                            "rate": _clamp(float(hp.get("rate", 0.0)), 0.0, 1.0)}
    return out


def to_json(cfg: dict) -> str:
    cfg = validate_config(cfg)
    cfg["updated_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return json.dumps(cfg, indent=2)


def from_json(text: str) -> dict:
    return validate_config(json.loads(text))
