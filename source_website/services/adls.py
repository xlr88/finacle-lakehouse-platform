"""
ADLS Gen2 access for the website.

Auth: DefaultAzureCredential -> uses your `az login` on the Mac.
Your user needs 'Storage Blob Data Contributor' on the storage account.
No account keys anywhere.
"""

from datagen.config import CONTROL_PATH


class AdlsRaw:
    def __init__(self, storage_account: str, container: str):
        from azure.identity import DefaultAzureCredential
        from azure.storage.filedatalake import DataLakeServiceClient

        self.storage_account = storage_account
        self.container = container
        self._service = DataLakeServiceClient(
            account_url=f"https://{storage_account}.dfs.core.windows.net",
            credential=DefaultAzureCredential(exclude_interactive_browser_credential=True),
        )
        self._fs = self._service.get_file_system_client(container)

    def uri(self, path: str) -> str:
        return f"abfss://{self.container}@{self.storage_account}.dfs.core.windows.net/{path}"

    # ---------- basic ops ----------
    def folder_has_files(self, folder: str) -> bool:
        from azure.core.exceptions import ResourceNotFoundError
        try:
            for p in self._fs.get_paths(path=folder.rstrip("/"), recursive=False):
                if not p.is_directory:
                    return True
        except ResourceNotFoundError:
            return False
        return False

    def upload_text(self, path: str, text: str, overwrite: bool = False):
        data = text.encode("utf-8")
        fc = self._fs.get_file_client(path)
        if overwrite:                                   # control file: mutable
            fc.upload_data(data, overwrite=True)
            return
        # Raw data is immutable. In azure-storage-file-datalake 12.26, upload_data(overwrite=False)
        # never creates the file (it only appends to an existing one) -> PathNotFound on new files.
        # So: refuse if the file exists, otherwise create it explicitly, then append + flush.
        from azure.core.exceptions import ResourceExistsError
        if fc.exists():
            raise ResourceExistsError(f"{path} already exists (raw is immutable)")
        parent = path.rsplit("/", 1)[0] if "/" in path else ""
        if parent:
            self._fs.get_directory_client(parent).create_directory()   # make sure dt= folder exists
        fc.create_file()
        if data:
            fc.append_data(data, offset=0, length=len(data))
        fc.flush_data(len(data))

    def read_text(self, path: str):
        from azure.core.exceptions import ResourceNotFoundError
        try:
            return self._fs.get_file_client(path).download_file().readall().decode("utf-8")
        except ResourceNotFoundError:
            return None

    # ---------- control file ----------
    def save_control(self, json_text: str):
        self.upload_text(CONTROL_PATH, json_text, overwrite=True)    # config is mutable, data is not

    def load_control(self):
        return self.read_text(CONTROL_PATH)

    # ---------- a full day ----------
    def upload_day(self, day) -> list:
        """Raw is immutable: if a dataset's dt= folder already has files, skip that dataset."""
        report = []
        folders = day.dataset_folders()
        groups = [
            ("manifest", [day.manifest_file]),
            ("customers", [day.customers_file]),
            ("accounts", [day.accounts_file]),
            ("transactions", day.transaction_files),   # last on purpose
        ]
        for name, files in groups:
            if not files:
                report.append({"dataset": name, "status": "NOT_WRITTEN", "detail": "file_mode = missing"})
                continue
            if self.folder_has_files(folders[name]):
                report.append({"dataset": name, "status": "SKIPPED",
                               "detail": f"{folders[name]} already has files (raw is immutable)"})
                continue
            for path, text in files:
                self.upload_text(path, text, overwrite=False)
            report.append({"dataset": name, "status": "UPLOADED", "detail": f"{len(files)} file(s) -> {self.uri(folders[name])}"})
        return report
