"""
SCD Type 2 change detection for the Gold dimensions (dim_customer, dim_account).

scd2_changes() compares today's cleaned Silver snapshot with the CURRENT dimension rows and returns
one DataFrame of changes, each row tagged with scd_action:

  INSERT_NEW   key never seen before          -> new row, effective_from = 1900-01-01
  EXPIRE       tracked attributes changed     -> close the old version (effective_to = date - 1, is_current = false)
  NEW_VERSION  (pairs with EXPIRE)            -> new row, effective_from = date
  CORRECT      changed again on the SAME date -> overwrite that day's version in place (keeps re-runs idempotent)

Unchanged keys produce nothing. The notebook applies the result with ONE atomic Delta MERGE on the surrogate key.

Surrogate keys: new rows (INSERT_NEW / NEW_VERSION) come back with sk = NULL. The dimension table declares the
surrogate key as a Delta IDENTITY column, so Delta assigns keys on insert, in parallel, at any volume.
EXPIRE / CORRECT rows carry their existing sk, so they match the target row in the MERGE.
Pure DataFrame logic (no I/O) so every case is unit tested in batch/tests/test_scd2.py.
"""

from datetime import date, timedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

LOW_DATE = date(1900, 1, 1)      # first known version of a key is valid "from the beginning"
HIGH_DATE = date(9999, 12, 31)   # open-ended current version

SCD_COLUMNS = ["record_hash", "effective_from", "effective_to", "is_current"]


def add_record_hash(df: DataFrame, tracked: list) -> DataFrame:
    """SHA-256 of the tracked attributes. One comparison detects a change in ANY of them (nulls included)."""
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("<NULL>")) for c in tracked]
    return df.withColumn("record_hash", F.sha2(F.concat_ws("||", *parts), 256))


def dim_columns(sk_col: str, key: str, tracked: list) -> list:
    return [sk_col, key, *tracked, *SCD_COLUMNS]


def scd2_changes(current_dim: DataFrame, snapshot: DataFrame, key: str, tracked: list,
                 sk_col: str, effective_date: date) -> DataFrame:
    """Return the SCD2 change set (dimension columns + scd_action). New rows have sk = NULL (identity assigns it)."""
    cols = dim_columns(sk_col, key, tracked)
    eff = F.lit(effective_date).cast("date")
    day_before = F.lit(effective_date - timedelta(days=1)).cast("date")

    snap = add_record_hash(snapshot.select(key, *tracked).dropDuplicates([key]), tracked).alias("s")
    cur = current_dim.filter(F.col("is_current")).select(*cols).alias("c")
    joined = snap.join(cur, F.col(f"s.{key}") == F.col(f"c.{key}"), "left")

    is_new = F.col(f"c.{sk_col}").isNull()
    changed = F.col(f"c.{sk_col}").isNotNull() & (F.col("s.record_hash") != F.col("c.record_hash"))
    same_day = F.col("c.effective_from") == eff

    def from_snapshot(df, eff_from, action):           # brand-new row: sk NULL -> Delta identity assigns it
        return df.select(F.lit(None).cast("bigint").alias(sk_col), F.col(f"s.{key}").alias(key),
                         *[F.col(f"s.{c}").alias(c) for c in tracked], F.col("s.record_hash").alias("record_hash"),
                         eff_from.alias("effective_from"), F.lit(HIGH_DATE).cast("date").alias("effective_to"),
                         F.lit(True).alias("is_current"), F.lit(action).alias("scd_action"))

    inserts = from_snapshot(joined.filter(is_new), F.lit(LOW_DATE).cast("date"), "INSERT_NEW")
    new_versions = from_snapshot(joined.filter(changed & ~same_day), eff, "NEW_VERSION")

    expires = joined.filter(changed & ~same_day).select(
        *[F.col(f"c.{c}").alias(c) for c in [sk_col, key, *tracked, "record_hash", "effective_from"]],
        day_before.alias("effective_to"), F.lit(False).alias("is_current"), F.lit("EXPIRE").alias("scd_action"))

    corrections = joined.filter(changed & same_day).select(
        F.col(f"c.{sk_col}").alias(sk_col), F.col(f"s.{key}").alias(key),
        *[F.col(f"s.{c}").alias(c) for c in tracked], F.col("s.record_hash").alias("record_hash"),
        F.col("c.effective_from").alias("effective_from"), F.lit(HIGH_DATE).cast("date").alias("effective_to"),
        F.lit(True).alias("is_current"), F.lit("CORRECT").alias("scd_action"))

    return (inserts.unionByName(new_versions).unionByName(expires).unionByName(corrections)
            .select(*cols, "scd_action"))
