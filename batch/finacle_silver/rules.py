"""
Silver data-quality rules for the Finacle batch pipeline.

Every function is DataFrame in -> DataFrame out, with no I/O, so it can be:
  - unit tested with pytest on tiny hand-made DataFrames (batch/tests/), and
  - imported unchanged by the Databricks notebook 02_silver_processing.

Order of work in Silver:
  standardise -> cast (try_cast, never fails) -> apply DQ rules (first failing rule wins)
  -> split valid / quarantine -> deduplicate valid on transaction_id -> flag orphan keys
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

VALID_TRANSACTION_TYPES = ["UPI", "POS", "ATM", "NEFT"]

# What the source sends: 2026-11-30T10:05:30+00:00 (ISO 8601 with offset)
TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ssXXX"

TXN_ID_COLUMNS = ["transaction_id", "customer_id", "account_id", "merchant_id"]

# Ordered: the FIRST rule a row fails is its quarantine reason.
DQ_RULE_NAMES = [
    "missing_transaction_id",
    "null_customer_id",
    "null_account_id",
    "amount_not_numeric",
    "non_positive_amount",
    "invalid_transaction_type",
    "bad_timestamp",
]


def _blank_to_null(col_name: str):
    """trim(); an empty string after trimming becomes null."""
    trimmed = F.trim(F.col(col_name))
    return F.when(trimmed == "", F.lit(None)).otherwise(trimmed)


# ----------------------------------------------------------------------------- transactions
def standardise_transactions(df: DataFrame) -> DataFrame:
    """Fix values that are wrong in format but right in meaning ('  C1001 ' -> 'C1001', 'upi' -> 'UPI')."""
    for c in TXN_ID_COLUMNS:
        df = df.withColumn(c, _blank_to_null(c))
    return (df
            .withColumn("merchant_name", _blank_to_null("merchant_name"))
            .withColumn("currency", F.upper(_blank_to_null("currency")))
            .withColumn("transaction_type", F.upper(_blank_to_null("transaction_type"))))


def cast_transactions(df: DataFrame) -> DataFrame:
    """Add typed columns next to the raw strings. try_* returns null instead of failing (ANSI-safe).

    Raw strings are kept so a quarantined row still shows exactly what the source sent.
    """
    return (df
            .withColumn("txn_amount_dec", F.expr("try_cast(trim(txn_amount) AS DECIMAL(18,2))"))
            .withColumn("transaction_ts",          # function form: the 'T' in the format can't break SQL quoting
                        F.try_to_timestamp(F.trim(F.col("transaction_timestamp")), F.lit(TIMESTAMP_FORMAT)))
            .withColumn("source_sequence_int", F.expr("try_cast(trim(source_sequence) AS INT)")))


def _rule_conditions():
    """(rule_name, condition that is TRUE when the row FAILS the rule). Expects cast_transactions output."""
    return [
        ("missing_transaction_id",   F.col("transaction_id").isNull()),
        ("null_customer_id",         F.col("customer_id").isNull()),
        ("null_account_id",          F.col("account_id").isNull()),
        ("amount_not_numeric",       F.col("txn_amount_dec").isNull()),          # text amounts, corrupt lines
        ("non_positive_amount",      F.col("txn_amount_dec") <= 0),
        ("invalid_transaction_type", F.col("transaction_type").isNull()
                                     | ~F.col("transaction_type").isin(VALID_TRANSACTION_TYPES)),
        ("bad_timestamp",            F.col("transaction_ts").isNull()),
    ]


def apply_dq_rules(df: DataFrame) -> DataFrame:
    """Add dq_failed_rule: name of the first failing rule, or null when the row is valid."""
    first_failure = F.lit(None).cast("string")
    for name, failed in reversed(_rule_conditions()):          # build from the last rule so the first wins
        first_failure = F.when(failed, F.lit(name)).otherwise(first_failure)
    return df.withColumn("dq_failed_rule", first_failure)


def split_valid_invalid(df: DataFrame):
    """Return (valid_df, quarantine_df) from apply_dq_rules output."""
    return (df.filter(F.col("dq_failed_rule").isNull()),
            df.filter(F.col("dq_failed_rule").isNotNull()))


def deduplicate(df: DataFrame, key: str = "transaction_id", order_by: str = "source_sequence_int") -> DataFrame:
    """Keep one row per key: the first one the source sent (lowest order_by)."""
    w = Window.partitionBy(key).orderBy(F.col(order_by).asc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def flag_orphans(txn_df: DataFrame, customers_df: DataFrame, accounts_df: DataFrame) -> DataFrame:
    """Keep every row; add customer_key_valid / account_key_valid (false = key not in the master)."""
    cust_keys = customers_df.select(F.col("customer_id").alias("_cust_key")).distinct()
    acct_keys = accounts_df.select(F.col("account_id").alias("_acct_key")).distinct()
    return (txn_df
            .join(F.broadcast(cust_keys), txn_df["customer_id"] == F.col("_cust_key"), "left")
            .join(F.broadcast(acct_keys), txn_df["account_id"] == F.col("_acct_key"), "left")
            .withColumn("customer_key_valid", F.col("_cust_key").isNotNull())
            .withColumn("account_key_valid", F.col("_acct_key").isNotNull())
            .drop("_cust_key", "_acct_key"))


# ----------------------------------------------------------------------------- masters
def clean_master(df: DataFrame, key: str, order_by: str = "ingestion_timestamp") -> DataFrame:
    """Trim every string column, drop rows with no business key, keep one row per key."""
    for c, dtype in df.dtypes:
        if dtype == "string" and not c.startswith("_"):
            df = df.withColumn(c, _blank_to_null(c))
    df = df.filter(F.col(key).isNotNull())
    w = Window.partitionBy(key).orderBy(F.col(order_by).desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
