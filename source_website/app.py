"""
Finacle Source Simulator — Streamlit control panel.

Run:  streamlit run app.py

Tabs
  🎛️ Control panel  -> decide what the scheduled 05:30 IST run generates (on/off, preset, issues)
                       and save it to finacle-raw/_control/simulator_config.json
  📦 Batch           -> generate a day now: preview, download, save locally, upload to ADLS (backfills)
  🌊 Streaming       -> send events to Event Hubs (or a local dry-run file) with issues + fraud buttons
  ℹ️ Columns & issues -> reference
"""

from datetime import date, datetime, timedelta, timezone

import streamlit as st

from datagen import build_day, from_json, to_json
from datagen import pools
from datagen.batch import TXN_COLUMNS
from datagen.config import (BATCH_PRESETS, BATCH_RATE_FIELDS, CONTROL_PATH, FILE_MODES, MAX_EXCLUSIVE_RATE,
                            STREAM_PRESETS, STREAM_RATE_FIELDS, batch_preset, default_config,
                            matching_preset, stream_preset, validate_batch, validate_stream)
from datagen.masters import ACCOUNT_COLUMNS, CUSTOMER_COLUMNS
from datagen.stream import EVENT_COLUMNS
from services import local_store
from services.settings import load_settings
from services.stream_runner import StreamRunner

IST = timezone(timedelta(hours=5, minutes=30))

st.set_page_config(page_title="Finacle Source Simulator", page_icon="🏦", layout="wide")
settings = load_settings()


# ───────────────────────────── cached resources ─────────────────────────────
@st.cache_resource
def get_runner() -> StreamRunner:
    return StreamRunner()


@st.cache_resource
def get_adls(account: str, container: str):
    from services.adls import AdlsRaw
    return AdlsRaw(account, container)


def adls_or_error():
    try:
        return get_adls(settings.storage_account, settings.raw_container)
    except Exception as exc:  # noqa: BLE001
        st.error(f"Could not create the ADLS client: {exc}")
        return None


def azure_hint(exc: Exception):
    st.error(f"ADLS call failed: {type(exc).__name__}: {exc}")
    st.info("Check: `az login` on this Mac, and your user has **Storage Blob Data Contributor** on "
            f"`{settings.storage_account}`.")


def today_ist() -> date:
    return datetime.now(IST).date()


# ───────────────────────────── batch settings form ──────────────────────────
def _k(p, name):
    return f"{p}_{name}"


def _state_from_batch(p: str, b: dict):
    b = validate_batch(b)
    s = st.session_state
    s[_k(p, "preset")] = matching_preset(b)
    s[_k(p, "row_count")] = b["row_count"]
    s[_k(p, "seed")] = b["seed"]
    s[_k(p, "dup")] = round(b["duplicate_rate"] * 100, 3)
    for key, _, _ in BATCH_RATE_FIELDS:
        s[_k(p, f"rate_{key}")] = round(b["rates"][key] * 100, 3)
    s[_k(p, "hot_cust")] = b["hot_key"]["customer_id"]
    s[_k(p, "hot_rate")] = round(b["hot_key"]["rate"] * 100, 3)
    s[_k(p, "num_files")] = b["num_files"]
    s[_k(p, "corrupt")] = b["corrupt_lines"]
    s[_k(p, "file_mode")] = b["file_mode"]
    s[_k(p, "new_col")] = b["new_column"]


def _batch_from_state(p: str) -> dict:
    s = st.session_state
    return {
        "row_count": int(s[_k(p, "row_count")]),
        "seed": int(s[_k(p, "seed")]),
        "duplicate_rate": s[_k(p, "dup")] / 100,
        "rates": {key: s[_k(p, f"rate_{key}")] / 100 for key, _, _ in BATCH_RATE_FIELDS},
        "hot_key": {"customer_id": s[_k(p, "hot_cust")], "rate": s[_k(p, "hot_rate")] / 100},
        "num_files": int(s[_k(p, "num_files")]),
        "corrupt_lines": int(s[_k(p, "corrupt")]),
        "file_mode": s[_k(p, "file_mode")],
        "new_column": bool(s[_k(p, "new_col")]),
    }


def _on_preset(p: str):
    name = st.session_state[_k(p, "preset")]
    if name != "custom":
        seed = st.session_state.get(_k(p, "seed"), 42)
        b = batch_preset(name)
        b["seed"] = seed
        _state_from_batch(p, b)


def batch_settings_form(p: str, initial: dict):
    if _k(p, "row_count") not in st.session_state:
        _state_from_batch(p, initial)

    c1, c2, c3 = st.columns([2, 1, 1])
    c1.selectbox("Preset", [*BATCH_PRESETS, "custom"], key=_k(p, "preset"), on_change=_on_preset, args=(p,),
                 help="Pick a preset, then fine-tune below. Changing any value makes it 'custom'.")
    c2.number_input("Rows (base)", min_value=0, max_value=2_000_000, step=1000, key=_k(p, "row_count"))
    c3.number_input("Seed", min_value=0, step=1, key=_k(p, "seed"),
                    help="Same date + same settings + same seed = identical files (good for backfills).")

    with st.expander("Row-level issues — % of base rows (each row gets at most one)", expanded=True):
        cols = st.columns(5)
        for i, (key, label, help_text) in enumerate(BATCH_RATE_FIELDS):
            cols[i % 5].number_input(f"{label} %", min_value=0.0, max_value=50.0, step=0.5, format="%.2f",
                                     key=_k(p, f"rate_{key}"), help=help_text)

    with st.expander("Duplicates, skew, files & schema", expanded=True):
        c1, c2, c3 = st.columns(3)
        c1.number_input("Duplicate rows % (exact copies)", 0.0, 50.0, step=0.5, format="%.2f", key=_k(p, "dup"))
        c1.number_input("Corrupt lines (3 of 11 columns)", 0, 10_000, step=1, key=_k(p, "corrupt"))
        c2.selectbox("Hot customer (skew)", pools.CUSTOMERS, key=_k(p, "hot_cust"))
        c2.number_input("Hot customer share %", 0.0, 100.0, step=5.0, format="%.1f", key=_k(p, "hot_rate"),
                        help="% of rows forced onto this customer's accounts -> data skew on customer_id")
        c3.number_input("Number of files (small-files issue)", 1, 500, step=1, key=_k(p, "num_files"))
        c3.selectbox("File mode", FILE_MODES, key=_k(p, "file_mode"),
                     help="header_only = 0 data rows · missing = no transactions file at all")
        c3.checkbox("Schema drift: add new column `channel`", key=_k(p, "new_col"))

    batch = _batch_from_state(p)
    total = sum(batch["rates"].values())
    if total > MAX_EXCLUSIVE_RATE:
        st.error(f"Row-level issues add up to {total:.0%} — keep it under {MAX_EXCLUSIVE_RATE:.0%}.")
        return None
    st.caption(f"Settings match preset: **{matching_preset(validate_batch(batch))}** · "
               f"row-level issues total {total:.1%} · clean rows ≈ {1 - total:.1%}")
    return batch


# ───────────────────────────── day output view ──────────────────────────────
def show_day(day):
    m = day.manifest
    c, e = m["counts"], m["expected"]
    cols = st.columns(6)
    cols[0].metric("Base rows", f"{c['base_rows']:,}")
    cols[1].metric("Rows written", f"{c['data_rows_written']:,}", help="base + duplicates")
    cols[2].metric("Transaction files", c["transaction_files"])
    cols[3].metric("Expected quarantine", f"{e['silver_quarantine']:,}")
    cols[4].metric("Expected valid (unique)", f"{e['silver_valid_unique']:,}")
    cols[5].metric("Master changes today", f"{c['customers_changed_today']} cust · {c['accounts_changed_today']} acct")

    issue_rows = [{"issue": k.replace("category_", ""), "rows": v} for k, v in c.items()
                  if k.startswith("category_") and v]
    issue_rows += [{"issue": "duplicate_rows", "rows": c["duplicate_rows"]},
                   {"issue": "corrupt_lines", "rows": c["corrupt_lines"]},
                   {"issue": "hot_key_rows", "rows": c["hot_key_rows"]}]
    left, right = st.columns([1, 2])
    left.markdown("**Ground truth (manifest)**")
    left.dataframe(issue_rows, hide_index=True, width="stretch")
    right.markdown("**Preview — first 50 transaction rows** (values shown as text)")
    preview = [{k: ("" if v is None else str(v)) for k, v in r.items()} for r in day.preview_transactions]
    right.dataframe(preview, hide_index=True, width="stretch", height=300)

    with st.expander("SCD2 master changes on this date"):
        st.write("Customers", day.master_changes.get("customers", []))
        st.write("Accounts", day.master_changes.get("accounts", []))
    with st.expander("Files"):
        st.write([p for p, _ in day.files_in_upload_order()])
    with st.expander("manifest.json"):
        st.json(m, expanded=False)


# ───────────────────────────── sidebar ──────────────────────────────────────
with st.sidebar:
    st.header("🏦 Finacle Source Simulator")
    st.caption(f"IST now: {datetime.now(IST):%Y-%m-%d %H:%M}")
    st.markdown(f"**Storage**: `{settings.storage_account}` / `{settings.raw_container}`")
    st.markdown(f"**Control file**: `{CONTROL_PATH}`")
    st.markdown(f"**Event Hubs**: {'✅ configured' if settings.eventhub_configured else '⚪ not set (dry run only)'}")
    st.markdown(f"**Local output**: `{settings.output_dir}`")
    st.divider()
    st.caption("ADLS auth = `az login` (DefaultAzureCredential). Event Hubs = Send-only connection string in `.env`.")

st.title("Finacle Source Simulator")
st.caption("Fake upstream Finacle system for the batch lakehouse and the finacle_rt streaming pipeline.")

tab_control, tab_batch, tab_stream, tab_ref = st.tabs(
    ["🎛️ Control panel (scheduled run)", "📦 Batch (manual / backfill)", "🌊 Streaming", "ℹ️ Columns & issues"])


# ───────────────────────────── 🎛️ control panel ─────────────────────────────
def _load_control_into_state(source: str):
    try:
        if source == "adls":
            adls = get_adls(settings.storage_account, settings.raw_container)
            text = adls.load_control()
        else:
            text = local_store.load_control(settings.output_dir)
        if text is None:
            st.session_state["ctl_msg"] = ("warning", f"No control file found in {source} — showing defaults.")
            cfg = default_config()
        else:
            cfg = from_json(text)
            st.session_state["ctl_msg"] = ("success", f"Loaded control file from {source} "
                                                      f"(updated_at {cfg.get('updated_at')}).")
        st.session_state["ctl_enabled"] = cfg["enabled"]
        _state_from_batch("ctl", cfg["batch"])
        st.session_state["ctl_loaded"] = cfg
    except Exception as exc:  # noqa: BLE001
        st.session_state["ctl_msg"] = ("error", f"Load from {source} failed: {type(exc).__name__}: {exc}")


with tab_control:
    if "ctl_enabled" not in st.session_state:
        local_text = local_store.load_control(settings.output_dir)
        start_cfg = from_json(local_text) if local_text else default_config()
        st.session_state["ctl_enabled"] = start_cfg["enabled"]
        st.session_state["ctl_loaded"] = start_cfg
        _state_from_batch("ctl", start_cfg["batch"])

    next_date = today_ist()
    st.subheader("What should tomorrow's scheduled run generate?")
    st.markdown(
        f"The Databricks Job runs **notebook 00 at 05:30 IST** and reads this control file. "
        f"Tomorrow's run processes **processing_date = {next_date}** (run date − 1 day). "
        f"The Mac does **not** need to be on at 05:30.")

    b1, b2, _ = st.columns([1, 1, 3])
    b1.button("⬇️ Load from ADLS", on_click=_load_control_into_state, args=("adls",), width="stretch")
    b2.button("⬇️ Load local copy", on_click=_load_control_into_state, args=("local",), width="stretch")
    if "ctl_msg" in st.session_state:
        level, text = st.session_state["ctl_msg"]
        getattr(st, level)(text)

    st.toggle("**Generate data on the scheduled run** (off → notebook 00 exits with SKIPPED)", key="ctl_enabled")
    ctl_batch = batch_settings_form("ctl", default_config()["batch"])

    if ctl_batch is not None:
        cfg = {"enabled": st.session_state["ctl_enabled"], "batch": ctl_batch}
        a1, a2, a3 = st.columns(3)
        if a1.button("💾 Save to ADLS (scheduled run uses this)", type="primary", width="stretch"):
            text = to_json(cfg)
            adls = adls_or_error()
            if adls:
                try:
                    adls.save_control(text)
                    local_store.save_control(text, settings.output_dir)
                    st.success(f"Saved → {adls.uri(CONTROL_PATH)} (and a local copy).")
                except Exception as exc:  # noqa: BLE001
                    azure_hint(exc)
        if a2.button("💾 Save local copy only", width="stretch"):
            path = local_store.save_control(to_json(cfg), settings.output_dir)
            st.success(f"Saved → {path}. Not uploaded — the scheduled run won't see it yet.")
        preview_clicked = a3.button(f"👀 Preview the {next_date} run", width="stretch")

        with st.expander("Control file JSON (what will be saved)"):
            st.code(to_json(cfg), language="json")

        if preview_clicked:
            if not st.session_state["ctl_enabled"]:
                st.warning("Generation is OFF — the scheduled run will exit with status SKIPPED and land no files.")
            else:
                with st.spinner("Generating preview…"):
                    show_day(build_day(next_date, ctl_batch, matching_preset(validate_batch(ctl_batch))))


# ───────────────────────────── 📦 batch ─────────────────────────────────────
def _copy_ctl_to_batch():
    if "ctl_row_count" in st.session_state:
        _state_from_batch("bat", _batch_from_state("ctl"))


with tab_batch:
    st.subheader("Generate a day now (manual run, demo or backfill)")
    c1, c2 = st.columns([1, 3])
    proc_date = c1.date_input("processing_date", value=today_ist() - timedelta(days=1), key="bat_date")
    c2.button("📋 Copy settings from Control panel", on_click=_copy_ctl_to_batch)
    bat_batch = batch_settings_form("bat", batch_preset("normal_day"))

    if bat_batch is not None and st.button("⚙️ Generate", type="primary"):
        with st.spinner("Generating…"):
            st.session_state["bat_day"] = build_day(proc_date, bat_batch, matching_preset(validate_batch(bat_batch)))

    day = st.session_state.get("bat_day")
    if day is not None:
        st.divider()
        st.markdown(f"### Output for {day.processing_date}")
        show_day(day)
        a1, a2, a3 = st.columns(3)
        a1.download_button("⬇️ Download zip", data=local_store.day_zip(day),
                           file_name=f"finacle_raw_{day.processing_date}.zip", mime="application/zip",
                           width="stretch")
        overwrite_local = a2.checkbox("Overwrite local copy if it exists", value=False)
        if a2.button("💾 Save to local folder", width="stretch"):
            st.dataframe(local_store.save_day(day, settings.output_dir, overwrite=overwrite_local), hide_index=True)
        if a3.button("☁️ Upload to ADLS finacle-raw", type="primary", width="stretch"):
            adls = adls_or_error()
            if adls:
                try:
                    with st.spinner("Uploading…"):
                        report = adls.upload_day(day)
                    st.dataframe(report, hide_index=True, width="stretch")
                    if any(r["status"] == "SKIPPED" for r in report):
                        st.info("SKIPPED = that dt= folder already had files. Raw is immutable — "
                                "this is the 're-sent file' scenario working as designed.")
                except Exception as exc:  # noqa: BLE001
                    azure_hint(exc)


# ───────────────────────────── 🌊 streaming ─────────────────────────────────
def _state_from_stream(s_cfg: dict):
    s_cfg = validate_stream(s_cfg)
    s = st.session_state
    s["str_eps"] = float(s_cfg["events_per_sec"])
    s["str_dup"] = round(s_cfg["duplicate_rate"] * 100, 3)
    for key, _, _ in STREAM_RATE_FIELDS:
        s[f"str_rate_{key}"] = round(s_cfg["rates"][key] * 100, 3)
    s["str_hot_cust"] = s_cfg["hot_partition"]["customer_id"]
    s["str_hot_rate"] = round(s_cfg["hot_partition"]["rate"] * 100, 3)


def _stream_from_state() -> dict:
    s = st.session_state
    return {
        "events_per_sec": s["str_eps"],
        "duplicate_rate": s["str_dup"] / 100,
        "rates": {key: s[f"str_rate_{key}"] / 100 for key, _, _ in STREAM_RATE_FIELDS},
        "hot_partition": {"customer_id": s["str_hot_cust"], "rate": s["str_hot_rate"] / 100},
    }


def _on_stream_preset():
    _state_from_stream(stream_preset(st.session_state["str_preset"]))


with tab_stream:
    runner = get_runner()
    if "str_eps" not in st.session_state:
        st.session_state["str_preset"] = "normal_day"
        _state_from_stream(stream_preset("normal_day"))

    st.subheader("Send live events")
    st.markdown("Start → stream for 10–15 min (use the fraud buttons) → Stop → run the `availableNow` streaming job.")

    c1, c2, c3 = st.columns([1, 1, 2])
    c1.selectbox("Preset", list(STREAM_PRESETS), key="str_preset", on_change=_on_stream_preset)
    c2.number_input("Events / sec", 0.5, 50.0, step=0.5, key="str_eps")
    targets = ["Dry run (local .jsonl)"] + (["Azure Event Hubs"] if settings.eventhub_configured else [])
    c3.radio("Target", targets, key="str_target", horizontal=True,
             help="Event Hubs appears once EVENTHUB_CONNECTION_STRING is set in .env")

    with st.expander("Issues — % of events", expanded=True):
        cols = st.columns(4)
        for i, (key, label, help_text) in enumerate(STREAM_RATE_FIELDS):
            cols[i % 4].number_input(f"{label} %", 0.0, 50.0, step=0.5, format="%.2f",
                                     key=f"str_rate_{key}", help=help_text)
        cols[2].number_input("Duplicate resend %", 0.0, 50.0, step=0.5, format="%.2f", key="str_dup",
                             help="Same event re-sent 2–20 s later (producer retry)")
        cols[3].selectbox("Hot partition customer", pools.CUSTOMERS, key="str_hot_cust")
        cols[3].number_input("Hot partition share %", 0.0, 100.0, step=5.0, format="%.1f", key="str_hot_rate",
                             help="These events use partition_key = customer -> one Event Hubs partition gets hot")

    stream_cfg = _stream_from_state()
    try:
        validate_stream(stream_cfg)
        cfg_ok = True
    except ValueError as exc:
        st.error(str(exc))
        cfg_ok = False

    b1, b2, b3 = st.columns(3)
    if b1.button("▶️ Start", type="primary", disabled=runner.running or not cfg_ok, width="stretch"):
        try:
            if st.session_state["str_target"] == "Azure Event Hubs":
                from services.eventhub import EventHubSink
                sink = EventHubSink(settings.eventhub_connection_string, settings.eventhub_name)
            else:
                from services.eventhub import LocalJsonlSink
                sink = LocalJsonlSink(settings.output_dir)
            runner.start(stream_cfg, sink)
            st.rerun()
        except Exception as exc:  # noqa: BLE001
            st.error(f"Could not start: {type(exc).__name__}: {exc}")
    if b2.button("🔄 Apply changes while running", disabled=not runner.running or not cfg_ok, width="stretch"):
        runner.update_config(stream_cfg)
        st.toast("New rates applied")
    if b3.button("⏹️ Stop", disabled=not runner.running, width="stretch"):
        runner.stop()
        st.rerun()

    st.markdown("**Scenarios** (while running)")
    f1, f2, f3, f4 = st.columns(4)
    if f1.button("💰 High value (>10,000)", disabled=not runner.running, width="stretch"):
        runner.inject("high_value")
    if f2.button("⚡ Rapid burst (5 txns, 1 customer)", disabled=not runner.running, width="stretch"):
        runner.inject("rapid_burst")
    if f3.button("🏪 Merchant flood (12 txns)", disabled=not runner.running, width="stretch"):
        runner.inject("merchant_flood")
    if f4.button("🚀 Traffic spike ×10 for 30 s", disabled=not runner.running, width="stretch"):
        runner.burst(10, 30)

    @st.fragment(run_every=2)
    def live_stats():
        snap = get_runner().snapshot()
        status = "🟢 running" if snap["running"] else "⚪ stopped"
        if snap.get("burst_active"):
            status += " · 🚀 spike"
        st.markdown(f"**Status:** {status} · **Sink:** {snap['sink'] or '—'}"
                    + (f" · `{snap['sink_path']}`" if snap.get("sink_path") else ""))
        m1, m2, m3 = st.columns(3)
        m1.metric("Events sent", f"{snap['sent']:,}")
        m2.metric("Errors", snap["errors"])
        hot = sum(v for k, v in snap["partition_keys"].items() if k != "(round-robin)")
        m3.metric("Hot-partition share", f"{hot / snap['sent']:.0%}" if snap["sent"] else "—")
        if snap["last_error"]:
            st.error(snap["last_error"])
        k1, k2 = st.columns([1, 2])
        k1.dataframe([{"kind": k, "events": v} for k, v in sorted(snap["kinds"].items(), key=lambda x: -x[1])],
                     hide_index=True, width="stretch")
        k2.dataframe(list(reversed(snap["last_events"])), hide_index=True, width="stretch", height=260)

    live_stats()
    st.download_button("⬇️ Download run stats (JSON)", data=runner.stats_json(),
                       file_name="stream_run_stats.json", mime="application/json")


# ───────────────────────────── ℹ️ reference ─────────────────────────────────
with tab_ref:
    st.subheader("Columns produced (business columns only — Bronze adds the metadata)")
    st.dataframe([
        {"output": "transactions/dt=D/transactions_D.csv", "columns": ", ".join(TXN_COLUMNS) + "  (+ channel on drift)"},
        {"output": "customers/dt=D/customers_D.csv", "columns": ", ".join(CUSTOMER_COLUMNS)},
        {"output": "accounts/dt=D/accounts_D.csv", "columns": ", ".join(ACCOUNT_COLUMNS)},
        {"output": "Event Hubs JSON event", "columns": ", ".join(EVENT_COLUMNS)},
        {"output": "_manifests/dt=D/manifest.json", "columns": "ground truth: counts per issue + expected Silver results"},
    ], hide_index=True, width="stretch")
    st.markdown("**Pools:** customers C1001–C1100 · accounts A5001–A5200 (each owned by exactly one customer) · "
                "orphans A9001–A9050 · merchants M001–M005 (45/25/15/10/5) · POS/UPI/ATM/NEFT · INR")
    st.subheader("Batch issues")
    st.dataframe([{"issue": k, "label": l, "expected handling": h} for k, l, h in BATCH_RATE_FIELDS],
                 hide_index=True, width="stretch")
    st.subheader("Streaming issues")
    st.dataframe([{"issue": k, "label": l, "expected handling": h} for k, l, h in STREAM_RATE_FIELDS],
                 hide_index=True, width="stretch")
