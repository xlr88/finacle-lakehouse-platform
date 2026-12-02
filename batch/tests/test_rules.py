"""
Unit tests for the Silver DQ rules. Each test builds a few rows by hand, including the nasty
cases the source simulator injects, and checks the rule result.

Run from the batch/ folder:  pytest -q
"""

from pyspark.sql import Row

from finacle_silver import (
    apply_dq_rules, cast_transactions, clean_master, deduplicate,
    flag_orphans, split_valid_invalid, standardise_transactions,
)

GOOD = dict(transaction_id="T1", customer_id="C1001", account_id="A5001", merchant_id="M001",
            merchant_name="Amazon", transaction_timestamp="2026-11-30T10:05:30+00:00",
            txn_amount="2500.00", currency="INR", transaction_type="UPI", source_sequence="1")


TXN_SCHEMA = ", ".join(f"{c} string" for c in GOOD)       # all strings, exactly like Bronze


def _txn(spark, *overrides):
    """Build string-only rows like Bronze: GOOD values with per-row overrides."""
    rows = [tuple({**GOOD, **o}[c] for c in GOOD) for o in overrides]
    return spark.createDataFrame(rows, TXN_SCHEMA)


def _run(df):
    return apply_dq_rules(cast_transactions(standardise_transactions(df)))


def _reasons(df):
    return [r["dq_failed_rule"] for r in _run(df).orderBy("source_sequence").collect()]


# ---------------------------------------------------------------- valid rows
def test_clean_row_passes(spark):
    assert _reasons(_txn(spark, {})) == [None]


def test_lowercase_type_and_whitespace_id_are_fixed_not_quarantined(spark):
    df = _txn(spark, {"transaction_type": "upi", "source_sequence": "1"},
                     {"customer_id": "  C1001 ", "source_sequence": "2"})
    out = _run(df).orderBy("source_sequence").collect()
    assert [r["dq_failed_rule"] for r in out] == [None, None]
    assert out[0]["transaction_type"] == "UPI"
    assert out[1]["customer_id"] == "C1001"


def test_amount_and_timestamp_are_typed(spark):
    row = (_run(_txn(spark, {}))
           .selectExpr("CAST(txn_amount_dec AS STRING) AS amt",
                       "date_format(transaction_ts, 'yyyy-MM-dd HH:mm:ss') AS ts")   # formatted in Spark (UTC)
           .first())
    assert row["amt"] == "2500.00"
    assert row["ts"] == "2026-11-30 10:05:30"   # +00:00 offset parsed correctly, machine timezone irrelevant


# ---------------------------------------------------------------- each rule catches its case
def test_each_injected_issue_hits_its_rule(spark):
    df = _txn(spark,
              {"customer_id": None,                         "source_sequence": "1"},
              {"account_id": "   ",                         "source_sequence": "2"},   # blank -> null
              {"txn_amount": "2,345.10",                    "source_sequence": "3"},   # amount as text
              {"txn_amount": "-120.50",                     "source_sequence": "4"},
              {"transaction_type": "CARD",                  "source_sequence": "5"},
              {"transaction_timestamp": "30/11/2026 10:05:30", "source_sequence": "6"},
              {"transaction_id": None,                      "source_sequence": "7"})
    assert _reasons(df) == ["null_customer_id", "null_account_id", "amount_not_numeric",
                            "non_positive_amount", "invalid_transaction_type", "bad_timestamp",
                            "missing_transaction_id"]


def test_corrupt_line_is_quarantined(spark):
    """A truncated line (3 of 11 columns) reaches Silver with nulls everywhere after account_id."""
    df = _txn(spark, {"merchant_id": None, "merchant_name": None, "transaction_timestamp": None,
                      "txn_amount": None, "currency": None, "transaction_type": None})
    assert _reasons(df) == ["amount_not_numeric"]


def test_zero_amount_is_quarantined(spark):
    assert _reasons(_txn(spark, {"txn_amount": "0"})) == ["non_positive_amount"]


def test_first_failing_rule_wins(spark):
    df = _txn(spark, {"customer_id": None, "txn_amount": "-5", "transaction_type": "CARD"})
    assert _reasons(df) == ["null_customer_id"]


def test_split_counts(spark):
    df = _txn(spark, {"source_sequence": "1"}, {"txn_amount": "-1", "source_sequence": "2"})
    valid, bad = split_valid_invalid(_run(df))
    assert (valid.count(), bad.count()) == (1, 1)


# ---------------------------------------------------------------- dedup
def test_dedup_keeps_first_sent_copy(spark):
    df = _txn(spark, {"source_sequence": "7", "merchant_name": "late copy"},
                     {"source_sequence": "3", "merchant_name": "first copy"},
                     {"transaction_id": "T2", "source_sequence": "5"})
    out = deduplicate(cast_transactions(df)).orderBy("transaction_id").collect()
    assert len(out) == 2
    assert out[0]["merchant_name"] == "first copy"


# ---------------------------------------------------------------- orphan keys
def test_orphan_account_is_flagged_not_dropped(spark):
    txn = _txn(spark, {"account_id": "A5001", "source_sequence": "1"},
                      {"account_id": "A9001", "source_sequence": "2"})
    customers = spark.createDataFrame([Row(customer_id="C1001")])
    accounts = spark.createDataFrame([Row(account_id="A5001")])
    out = flag_orphans(txn, customers, accounts).orderBy("source_sequence").collect()
    assert len(out) == 2
    assert [r["account_key_valid"] for r in out] == [True, False]
    assert [r["customer_key_valid"] for r in out] == [True, True]


# ---------------------------------------------------------------- masters
def test_clean_master_trims_drops_null_keys_and_dedups(spark):
    df = spark.createDataFrame([
        Row(customer_id=" C1001 ", city="Pune ",  ingestion_timestamp="2026-11-30 06:00:00"),
        Row(customer_id="C1001",   city="Mumbai", ingestion_timestamp="2026-11-30 07:00:00"),
        Row(customer_id="  ",      city="Delhi",  ingestion_timestamp="2026-11-30 06:00:00"),
    ])
    out = clean_master(df, "customer_id").collect()
    assert len(out) == 1
    assert out[0]["customer_id"] == "C1001"
    assert out[0]["city"] == "Mumbai"           # latest ingestion wins
