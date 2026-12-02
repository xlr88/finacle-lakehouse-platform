"""
Customer and account master snapshots (feed SCD2 dim_customer / dim_account).

Design:
  - A base snapshot is built from a fixed seed.
  - It is replayed forward one day at a time from MASTER_START_DATE.
    Each day ~2% of customers and ~2% of accounts change one attribute,
    seeded by the date.
  - So any processing_date regenerates the exact same snapshot with no
    stored state -> backfills are reproducible.
  - MASTER_CHANGE_RATE is a constant on purpose: if it were a control-panel
    setting, changing it would rewrite history for every past date.
"""

import random
from datetime import date, timedelta

from .pools import ACCOUNT_OWNER, ACCOUNTS, CUSTOMERS, MASTER_SEED

MASTER_START_DATE = date(2026, 1, 1)
MASTER_CHANGE_RATE = 0.02

FIRST_NAMES = ["Aarav", "Vivaan", "Aditya", "Ananya", "Diya", "Ishaan", "Kavya", "Rohan",
               "Sneha", "Arjun", "Priya", "Rahul", "Meera", "Karthik", "Pooja", "Nikhil",
               "Lakshmi", "Siddharth", "Neha", "Varun"]
LAST_NAMES = ["Sharma", "Reddy", "Iyer", "Patel", "Nair", "Gupta", "Rao", "Menon",
              "Kulkarni", "Singh", "Das", "Joshi", "Verma", "Pillai", "Mehta"]
CITIES = ["Mumbai", "Pune", "Bengaluru", "Hyderabad", "Chennai", "Delhi", "Kolkata", "Ahmedabad"]
SEGMENTS = ["RETAIL", "PREMIUM", "CORPORATE"]
SEGMENT_WEIGHTS = [70, 20, 10]
KYC_STATUSES = ["VERIFIED", "PENDING", "EXPIRED"]
KYC_WEIGHTS = [85, 10, 5]
ACCOUNT_TYPES = ["SAVINGS", "CURRENT", "SALARY"]
ACCOUNT_TYPE_WEIGHTS = [60, 25, 15]
BRANCH_CODES = [f"BR{i:03d}" for i in range(1, 21)]
ACCOUNT_STATUSES = ["ACTIVE", "DORMANT", "FROZEN", "CLOSED"]
ACCOUNT_STATUS_WEIGHTS = [85, 8, 4, 3]

CUSTOMER_COLUMNS = ["customer_id", "customer_name", "segment", "city", "kyc_status", "processing_date"]
ACCOUNT_COLUMNS = ["account_id", "customer_id", "account_type", "branch_code", "account_status", "processing_date"]

# Which attribute changes, and how often (weights)
CUSTOMER_CHANGE_ATTRS = (["city", "segment", "kyc_status"], [60, 25, 15])
ACCOUNT_CHANGE_ATTRS = (["account_status", "branch_code"], [70, 30])

_VALUES = {
    "city": (CITIES, None),
    "segment": (SEGMENTS, SEGMENT_WEIGHTS),
    "kyc_status": (KYC_STATUSES, KYC_WEIGHTS),
    "account_status": (ACCOUNT_STATUSES, ACCOUNT_STATUS_WEIGHTS),
    "branch_code": (BRANCH_CODES, None),
}


def _base_customers() -> dict:
    rng = random.Random(MASTER_SEED + 1)
    out = {}
    for cid in CUSTOMERS:
        out[cid] = {
            "customer_id": cid,
            "customer_name": f"{rng.choice(FIRST_NAMES)} {rng.choice(LAST_NAMES)}",
            "segment": rng.choices(SEGMENTS, SEGMENT_WEIGHTS)[0],
            "city": rng.choice(CITIES),
            "kyc_status": rng.choices(KYC_STATUSES, KYC_WEIGHTS)[0],
        }
    return out


def _base_accounts() -> dict:
    rng = random.Random(MASTER_SEED + 2)
    out = {}
    for aid in ACCOUNTS:
        out[aid] = {
            "account_id": aid,
            "customer_id": ACCOUNT_OWNER[aid],          # same owner map as transactions
            "account_type": rng.choices(ACCOUNT_TYPES, ACCOUNT_TYPE_WEIGHTS)[0],
            "branch_code": rng.choice(BRANCH_CODES),
            "account_status": rng.choices(ACCOUNT_STATUSES, ACCOUNT_STATUS_WEIGHTS)[0],
        }
    return out


def _new_value(rng: random.Random, attr: str, current: str) -> str:
    values, weights = _VALUES[attr]
    options = [v for v in values if v != current]
    if weights:
        w = [wt for v, wt in zip(values, weights) if v != current]
        return rng.choices(options, w)[0]
    return rng.choice(options)


def _apply_changes(rows: dict, attrs_weights: tuple, rng: random.Random) -> list:
    attrs, weights = attrs_weights
    keys = sorted(rows)
    n = max(1, round(len(keys) * MASTER_CHANGE_RATE))
    changes = []
    for key in rng.sample(keys, n):
        attr = rng.choices(attrs, weights)[0]
        old = rows[key][attr]
        new = _new_value(rng, attr, old)
        rows[key][attr] = new
        changes.append({"id": key, "attribute": attr, "old": old, "new": new})
    return changes


def snapshot(processing_date: date) -> tuple:
    """Return (customers_rows, accounts_rows, changes_on_this_date)."""
    customers = _base_customers()
    accounts = _base_accounts()
    changes = {"customers": [], "accounts": []}

    day = MASTER_START_DATE + timedelta(days=1)
    while day <= processing_date:
        rng = random.Random(f"master-{day.isoformat()}")   # str seed -> sha512, stable across runs
        c_changes = _apply_changes(customers, CUSTOMER_CHANGE_ATTRS, rng)
        a_changes = _apply_changes(accounts, ACCOUNT_CHANGE_ATTRS, rng)
        if day == processing_date:
            changes = {"customers": c_changes, "accounts": a_changes}
        day += timedelta(days=1)

    d = processing_date.isoformat()
    cust_rows = [{**customers[k], "processing_date": d} for k in sorted(customers)]
    acct_rows = [{**accounts[k], "processing_date": d} for k in sorted(accounts)]
    return cust_rows, acct_rows, changes
