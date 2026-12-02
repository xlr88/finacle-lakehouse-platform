"""Step-by-step ADLS check: shows exactly which call fails. Run from source_website/: python tests/adls_diag.py"""
import sys, traceback
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from services.settings import load_settings
from azure.identity import DefaultAzureCredential
from azure.storage.filedatalake import DataLakeServiceClient

s = load_settings()
print(f"storage_account={s.storage_account!r}  container={s.raw_container!r}")
svc = DataLakeServiceClient(f"https://{s.storage_account}.dfs.core.windows.net",
                            credential=DefaultAzureCredential(exclude_interactive_browser_credential=True))

def step(name, fn):
    try:
        out = fn(); print(f"OK   {name}" + (f" -> {out}" if out is not None else "")); return True
    except Exception as e:
        print(f"FAIL {name}: {type(e).__name__}: {str(e).splitlines()[0]}"); traceback.print_exc(limit=1); return False

step("1 list containers", lambda: [c.name for c in svc.list_file_systems()])
fs = svc.get_file_system_client(s.raw_container)
step("2 container exists", lambda: fs.exists())
step("3 list root", lambda: [p.name for p in fs.get_paths(recursive=False)][:10])
step("4 create dir _diag", lambda: fs.create_directory("_diag") and None)
step("5 write file in existing dir", lambda: fs.get_file_client("_diag/a.txt").upload_data(b"ok", overwrite=True) and None)
step("6 write file in NEW nested dir", lambda: fs.get_file_client("_diag/x/dt=2026-01-01/b.txt").upload_data(b"ok", overwrite=False) and None)
step("7 same write after creating parent dir (the fix)", lambda: (fs.create_directory("_diag/y/dt=2026-01-01"),
     fs.get_file_client("_diag/y/dt=2026-01-01/b.txt").upload_data(b"ok", overwrite=False)) and None)
from services.adls import AdlsRaw
raw = AdlsRaw(s.storage_account, s.raw_container)
step("8 AdlsRaw.upload_text new nested file (the real fix)", lambda: raw.upload_text("_diag/z/dt=2026-01-01/c.txt", "ok"))
def _second_write_must_fail():
    from azure.core.exceptions import ResourceExistsError
    try:
        raw.upload_text("_diag/z/dt=2026-01-01/c.txt", "again"); return "WRONG: overwrote an immutable file"
    except ResourceExistsError:
        return "blocked as expected (raw is immutable)"
step("9 second write to same file is blocked", _second_write_must_fail)
step("10 read back", lambda: raw.read_text("_diag/z/dt=2026-01-01/c.txt"))
