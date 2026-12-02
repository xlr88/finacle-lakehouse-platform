"""Local copies: same folder layout as finacle-raw, plus a zip for download."""

import io
import zipfile
from pathlib import Path

from datagen.config import CONTROL_PATH


def save_day(day, output_dir: Path, overwrite: bool = False) -> list:
    root = Path(output_dir) / "finacle-raw"
    report = []
    groups = [("manifest", [day.manifest_file]), ("customers", [day.customers_file]),
              ("accounts", [day.accounts_file]), ("transactions", day.transaction_files)]
    folders = day.dataset_folders()
    for name, files in groups:
        folder = root / folders[name]
        if not files:
            report.append({"dataset": name, "status": "NOT_WRITTEN", "detail": "file_mode = missing"})
            continue
        if folder.exists() and any(folder.iterdir()) and not overwrite:
            report.append({"dataset": name, "status": "SKIPPED", "detail": f"{folder} already has files"})
            continue
        folder.mkdir(parents=True, exist_ok=True)
        if overwrite:
            for old in folder.iterdir():
                if old.is_file():
                    old.unlink()
        for path, text in files:
            (root / path).write_text(text, encoding="utf-8")
        report.append({"dataset": name, "status": "SAVED", "detail": f"{len(files)} file(s) -> {folder}"})
    return report


def day_zip(day) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for path, text in day.files_in_upload_order():
            zf.writestr(f"finacle-raw/{path}", text)
    return buf.getvalue()


def save_control(json_text: str, output_dir: Path) -> Path:
    path = Path(output_dir) / "finacle-raw" / CONTROL_PATH
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json_text, encoding="utf-8")
    return path


def load_control(output_dir: Path):
    path = Path(output_dir) / "finacle-raw" / CONTROL_PATH
    return path.read_text(encoding="utf-8") if path.exists() else None
