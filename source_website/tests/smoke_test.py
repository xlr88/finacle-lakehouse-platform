"""
Smoke test for datagen — no Azure needed.

    python tests/smoke_test.py

Checks: every preset reconciles with its manifest, output is deterministic,
account -> customer is always consistent, masters change by date, the control
file round-trips, and the streaming generator produces every issue kind.
"""

import csv
import io
import sys
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from datagen import BATCH_PRESETS, STREAM_PRESETS, StreamGenerator, build_day, default_config, from_json, to_json  # noqa: E402
from datagen.config import batch_preset  # noqa: E402

D = date(2026, 3, 12)


def check_presets():
    for name in BATCH_PRESETS:
        day = build_day(D, batch_preset(name), name)
        m = day.manifest["counts"]
        data_rows, corrupt, ids = 0, 0, []
        for _, text in day.transaction_files:
            for r in csv.reader(io.StringIO(text)):
                if r[0] == "transaction_id":
                    continue
                if len(r) == 3:
                    corrupt += 1
                else:
                    data_rows += 1
                    ids.append(r[0])
        assert data_rows == m["data_rows_written"], name
        assert corrupt == m["corrupt_lines"], name
        assert len(ids) - len(set(ids)) == m["duplicate_rows"], name
        print(f"  ✅ {name:<11} files={m['transaction_files']:<3} rows={data_rows:<6} corrupt={corrupt:<3} "
              f"expected={day.manifest['expected']['silver_valid_unique']} valid / "
              f"{day.manifest['expected']['silver_quarantine']} quarantine")


def check_determinism():
    a = build_day(D, batch_preset("chaos"))
    b = build_day(D, batch_preset("chaos"))
    assert a.transaction_files == b.transaction_files
    assert a.customers_file == b.customers_file and a.accounts_file == b.accounts_file
    print("  ✅ same date + settings -> identical files")


def check_account_link():
    day = build_day(D, batch_preset("clean"))
    owner = {r["account_id"]: r["customer_id"] for r in csv.DictReader(io.StringIO(day.accounts_file[1]))}
    for _, text in day.transaction_files:
        for r in csv.DictReader(io.StringIO(text)):
            assert owner[r["account_id"]] == r["customer_id"]
    print("  ✅ every transaction's customer_id = owner of its account_id")


def check_masters():
    d1 = build_day(D, batch_preset("clean")).customers_file[1]
    d2 = build_day(D + timedelta(days=1), batch_preset("clean")).customers_file[1]
    strip = lambda t: [line.rsplit(",", 1)[0] for line in t.splitlines()[1:]]  # drop processing_date
    changed = sum(x != y for x, y in zip(strip(d1), strip(d2)))
    assert changed >= 1
    print(f"  ✅ masters change day to day ({changed} customer rows changed)")


def check_control_roundtrip():
    cfg = default_config("bad_day")
    cfg["enabled"] = False
    back = from_json(to_json(cfg))
    assert back["enabled"] is False and back["preset"] == "bad_day"
    print("  ✅ control file round-trips (enabled=false, preset=bad_day)")


def check_stream():
    gen = StreamGenerator(STREAM_PRESETS["chaos"], seed=7)
    gen.inject_high_value()
    gen.inject_rapid_burst()
    gen.inject_merchant_flood()
    kinds = Counter()
    t = datetime(2026, 3, 12, 10, 0, tzinfo=timezone.utc)
    for i in range(300):                       # simulate 300 seconds
        for ev in gen.make_events(5, now=t + timedelta(seconds=i)):
            kinds[ev.kind] += 1
    expected = {"clean", "null_customer", "null_account", "negative_amount", "late_within", "late_beyond",
                "poison", "duplicate_resend", "fraud_high_value", "fraud_rapid_burst", "fraud_merchant_flood"}
    missing = expected - set(kinds)
    assert not missing, missing
    print(f"  ✅ stream produced all {len(expected)} event kinds: {dict(kinds)}")


if __name__ == "__main__":
    print("datagen smoke test")
    check_presets()
    check_determinism()
    check_account_link()
    check_masters()
    check_control_roundtrip()
    check_stream()
    print("ALL GOOD ✅")
