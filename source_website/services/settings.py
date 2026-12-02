"""Environment settings (.env). Secrets never go in code or the control file."""

import os
from dataclasses import dataclass
from pathlib import Path

try:
    from dotenv import load_dotenv
    load_dotenv(Path(__file__).resolve().parent.parent / ".env")
except ImportError:  # python-dotenv is optional
    pass


@dataclass(frozen=True)
class Settings:
    storage_account: str
    raw_container: str
    eventhub_connection_string: str
    eventhub_name: str
    output_dir: Path

    @property
    def adls_configured(self) -> bool:
        return bool(self.storage_account and self.raw_container)

    @property
    def eventhub_configured(self) -> bool:
        return bool(self.eventhub_connection_string and self.eventhub_name)


def load_settings() -> Settings:
    root = Path(__file__).resolve().parent.parent
    out = os.getenv("LOCAL_OUTPUT_DIR", "output")
    return Settings(
        storage_account=os.getenv("STORAGE_ACCOUNT", "finacledataadls"),
        raw_container=os.getenv("RAW_CONTAINER", "finacle-raw"),
        eventhub_connection_string=os.getenv("EVENTHUB_CONNECTION_STRING", ""),
        eventhub_name=os.getenv("EVENTHUB_NAME", "finacle-transactions"),
        output_dir=(root / out) if not os.path.isabs(out) else Path(out),
    )
