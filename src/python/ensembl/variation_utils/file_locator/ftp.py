import os
from enum import Enum

from ..clients import core
from . import file_locator, utils


class InfrastructureType(Enum):
    OLD = "old"
    CURRENT = "current"


class StorageMediaType(Enum):
    DISK = "disk"
    SERVER = "server"


def _storage(variable):
    base = os.getenv(variable)
    if not base or base.startswith(("http://", "https://")):
        return StorageMediaType.SERVER
    return StorageMediaType.DISK


class OldFTPFileLocator(file_locator.FileLocator):
    def __init__(
        self,
        core_db_client: core.CoreDBClient = None,
        storage_media: StorageMediaType = None,
    ):
        super().__init__()
        self.storage_media = storage_media or _storage("OLD_FTP_NFS_DIR")
        self.core_db_client = core_db_client

    @property
    def core_db_client(self):
        return self._core_db_client

    @core_db_client.setter
    def core_db_client(self, client):
        self._core_db_client = client
        self.division = client.get_division() if client else "EnsemblVertebrates"
        self.assembly = client.get_assembly_default() if client else "GRCh38"

    @property
    def base_path(self):
        mirror = os.getenv("OLD_FTP_NFS_DIR", "")
        if self.storage_media == StorageMediaType.DISK or mirror.startswith(
            ("http://", "https://")
        ):
            return mirror
        if self.division != "EnsemblVertebrates":
            return "https://ftp.ensemblgenomes.org/pub"
        if self.assembly == "GRCh37":
            return "https://ftp.ensembl.org/pub/grch37"
        return "https://ftp.ensembl.org/pub"

    def locate_file(self, relative_path: str) -> str:
        self.file = os.path.join(self.base_path, relative_path)
        return self.file

    def copy_file(self, target_file: str) -> bool:
        if self.storage_media == StorageMediaType.DISK:
            return utils.copy_file(self.file, target_file)
        elif self.storage_media == StorageMediaType.SERVER:
            raise ValueError("Provide a mounted mirror for discovery")

    def get_division_segment(self):
        if self.division == "EnsemblVertebrates":
            return ""
        else:
            return f"{self.division[7:].lower()}"

    def get_version(self) -> int:
        if self._core_db_client is None:
            raise Exception("[ERROR] Cannot get version without a core db client")

        schema_version = self._core_db_client.get_schema_version()
        if self.division == "EnsemblVertebrates":
            return schema_version
        else:
            return str(int(schema_version) - 53)
