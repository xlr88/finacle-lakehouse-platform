"""
Fixed ID pools shared by batch and streaming.

Why this file exists:
  The old generator picked customer_id and account_id independently, so a
  transaction could say "account A5050 / customer C1077" while the accounts
  master says A5050 belongs to C1003. With SCD2 dimensions that breaks the
  fact -> dim_account -> dim_customer joins.

Fix:
  Every account gets exactly ONE owner, fixed by a seed (same every run).
  Transactions pick the ACCOUNT first, then take its owner as customer_id.
"""

import random

MASTER_SEED = 42

CUSTOMERS = [f"C{i}" for i in range(1001, 1101)]          # 100 customers
ACCOUNTS = [f"A{i}" for i in range(5001, 5201)]           # 200 accounts
ORPHAN_ACCOUNTS = [f"A{i}" for i in range(9001, 9051)]    # never in the master (orphan-key issue)

MERCHANTS = {
    "M001": "Amazon",
    "M002": "Walmart",
    "M003": "Target",
    "M004": "Starbucks",
    "M005": "Netflix",
}
MERCHANT_IDS = list(MERCHANTS)
MERCHANT_WEIGHTS = [45, 25, 15, 10, 5]                    # skewed: Amazon ~45%

TRANSACTION_TYPES = ["POS", "UPI", "ATM", "NEFT"]
INVALID_TRANSACTION_TYPES = ["CARD", "CHQ", "WALLET"]
CHANNELS = ["MOBILE", "WEB", "BRANCH", "ATM"]             # only used for the schema-drift column
CURRENCY = "INR"


def _build_account_owner() -> dict:
    """First 100 accounts -> one per customer (everyone has >= 1 account).
    Remaining 100 accounts -> random owners, fixed by MASTER_SEED."""
    rng = random.Random(MASTER_SEED)
    owner = {}
    for i, account_id in enumerate(ACCOUNTS):
        owner[account_id] = CUSTOMERS[i] if i < len(CUSTOMERS) else rng.choice(CUSTOMERS)
    return owner


ACCOUNT_OWNER = _build_account_owner()

CUSTOMER_ACCOUNTS: dict = {c: [] for c in CUSTOMERS}
for _acc, _cust in ACCOUNT_OWNER.items():
    CUSTOMER_ACCOUNTS[_cust].append(_acc)


def pick_merchant(rng: random.Random) -> tuple:
    merchant_id = rng.choices(MERCHANT_IDS, weights=MERCHANT_WEIGHTS)[0]
    return merchant_id, MERCHANTS[merchant_id]


def pick_account(rng: random.Random, hot_customer: str = None, hot_rate: float = 0.0) -> tuple:
    """Return (account_id, customer_id, is_hot). Customer always = account owner."""
    if hot_customer and hot_rate > 0 and rng.random() < hot_rate:
        account_id = rng.choice(CUSTOMER_ACCOUNTS[hot_customer])
        return account_id, hot_customer, True
    account_id = rng.choice(ACCOUNTS)
    return account_id, ACCOUNT_OWNER[account_id], False
