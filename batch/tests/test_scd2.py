"""
Unit tests for SCD2 change detection. Each test is one real-life situation for a customer dimension.

Run from the batch/ folder:  pytest -q
"""

from datetime import date

from finacle_gold import HIGH_DATE, LOW_DATE, add_record_hash, scd2_changes

KEY, SK, TRACKED = "customer_id", "customer_sk", ["segment", "city", "kyc_status"]
DIM_SCHEMA = ("customer_sk bigint, customer_id string, segment string, city string, kyc_status string, "
              "record_hash string, effective_from date, effective_to date, is_current boolean")
SNAP_SCHEMA = "customer_id string, segment string, city string, kyc_status string"
D1, D2 = date(2026, 11, 30), date(2026, 12, 1)


def _snapshot(spark, rows):
    return spark.createDataFrame(rows, SNAP_SCHEMA)


def _empty_dim(spark):
    return spark.createDataFrame([], DIM_SCHEMA)


def _dim_from(spark, rows):
    """rows: (sk, id, segment, city, kyc, effective_from, effective_to, is_current) -> dim with hashes."""
    df = spark.createDataFrame([(r[0], r[1], r[2], r[3], r[4], "", r[5], r[6], r[7]) for r in rows], DIM_SCHEMA)
    return add_record_hash(df.drop("record_hash"), TRACKED).select(*DIM_SCHEMA_COLS)


DIM_SCHEMA_COLS = [c.split()[0] for c in DIM_SCHEMA.split(", ")]


def _changes(spark, dim, snap, eff, start_sk):
    out = scd2_changes(dim, snap, KEY, TRACKED, SK, eff, start_sk)
    return sorted(out.collect(), key=lambda r: (r[KEY], r["scd_action"]))


# ---------------------------------------------------------------- first load
def test_first_load_inserts_everyone_from_1900_with_keys_1_to_n(spark):
    snap = _snapshot(spark, [("C1002", "RETAIL", "Pune", "VERIFIED"), ("C1001", "PREMIUM", "Mumbai", "VERIFIED")])
    rows = _changes(spark, _empty_dim(spark), snap, D1, start_sk=0)
    assert [r["scd_action"] for r in rows] == ["INSERT_NEW", "INSERT_NEW"]
    assert [r[SK] for r in rows] == [1, 2]                           # deterministic: ordered by business key
    assert all(r["effective_from"] == LOW_DATE and r["effective_to"] == HIGH_DATE and r["is_current"] for r in rows)


# ---------------------------------------------------------------- no change
def test_unchanged_customer_produces_no_rows(spark):
    dim = _dim_from(spark, [(1, "C1001", "RETAIL", "Pune", "VERIFIED", LOW_DATE, HIGH_DATE, True)])
    snap = _snapshot(spark, [("C1001", "RETAIL", "Pune", "VERIFIED")])
    assert _changes(spark, dim, snap, D2, start_sk=1) == []


# ---------------------------------------------------------------- attribute change
def test_changed_city_expires_old_version_and_adds_new_one(spark):
    dim = _dim_from(spark, [(1, "C1001", "RETAIL", "Pune", "VERIFIED", LOW_DATE, HIGH_DATE, True)])
    snap = _snapshot(spark, [("C1001", "RETAIL", "Mumbai", "VERIFIED")])
    expire, new = _changes(spark, dim, snap, D2, start_sk=1)

    assert expire["scd_action"] == "EXPIRE"
    assert (expire[SK], expire["city"], expire["effective_to"], expire["is_current"]) == (1, "Pune", D1, False)

    assert new["scd_action"] == "NEW_VERSION"
    assert (new[SK], new["city"], new["effective_from"], new["effective_to"], new["is_current"]) == \
           (2, "Mumbai", D2, HIGH_DATE, True)


def test_change_from_null_is_detected(spark):
    dim = _dim_from(spark, [(1, "C1001", "RETAIL", None, "VERIFIED", LOW_DATE, HIGH_DATE, True)])
    snap = _snapshot(spark, [("C1001", "RETAIL", "Pune", "VERIFIED")])
    assert [r["scd_action"] for r in _changes(spark, dim, snap, D2, start_sk=1)] == ["EXPIRE", "NEW_VERSION"]


# ---------------------------------------------------------------- new customer later
def test_new_customer_on_day_two_continues_surrogate_keys(spark):
    dim = _dim_from(spark, [(7, "C1001", "RETAIL", "Pune", "VERIFIED", LOW_DATE, HIGH_DATE, True)])
    snap = _snapshot(spark, [("C1001", "RETAIL", "Pune", "VERIFIED"), ("C1101", "RETAIL", "Delhi", "PENDING")])
    (row,) = _changes(spark, dim, snap, D2, start_sk=7)
    assert (row["scd_action"], row[KEY], row[SK], row["effective_from"]) == ("INSERT_NEW", "C1101", 8, LOW_DATE)


# ---------------------------------------------------------------- re-runs
def test_rerun_of_same_date_with_same_data_changes_nothing(spark):
    """After D2 was applied, the current version starts on D2. Re-running D2 must be a no-op."""
    dim = _dim_from(spark, [(1, "C1001", "RETAIL", "Pune",   "VERIFIED", LOW_DATE, D1, False),
                            (2, "C1001", "RETAIL", "Mumbai", "VERIFIED", D2, HIGH_DATE, True)])
    snap = _snapshot(spark, [("C1001", "RETAIL", "Mumbai", "VERIFIED")])
    assert _changes(spark, dim, snap, D2, start_sk=2) == []


def test_rerun_of_same_date_with_corrected_data_overwrites_in_place(spark):
    """If D2 is re-run with a fix, don't create a one-day version: correct D2's version, same surrogate key."""
    dim = _dim_from(spark, [(1, "C1001", "RETAIL", "Pune",   "VERIFIED", LOW_DATE, D1, False),
                            (2, "C1001", "RETAIL", "Mumbai", "VERIFIED", D2, HIGH_DATE, True)])
    snap = _snapshot(spark, [("C1001", "RETAIL", "Chennai", "VERIFIED")])
    (row,) = _changes(spark, dim, snap, D2, start_sk=2)
    assert (row["scd_action"], row[SK], row["city"], row["effective_from"], row["is_current"]) == \
           ("CORRECT", 2, "Chennai", D2, True)


def test_history_rows_are_never_touched(spark):
    dim = _dim_from(spark, [(1, "C1001", "RETAIL", "Pune",   "VERIFIED", LOW_DATE, D1, False),
                            (2, "C1001", "RETAIL", "Mumbai", "VERIFIED", D2, HIGH_DATE, True)])
    snap = _snapshot(spark, [("C1001", "PREMIUM", "Mumbai", "VERIFIED")])
    rows = _changes(spark, dim, snap, date(2026, 12, 2), start_sk=2)
    assert {r[SK] for r in rows if r["scd_action"] == "EXPIRE"} == {2}      # only the current row is expired
