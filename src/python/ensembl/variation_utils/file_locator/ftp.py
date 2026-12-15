import os
import re
from enum import Enum

from ..clients import core, metadata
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


class FTPFileLocator(file_locator.FileLocator):
    def __init__(
        self,
        metadata_client: metadata.MetadataDBClient = None,
        storage_media: StorageMediaType = None,
    ):
        super().__init__()
        self.metadata_client = metadata_client
        self.storage_media = storage_media or _storage("FTP_NFS_DIR")

    @property
    def storage_media(self):
        return self._storage_media

    @storage_media.setter
    def storage_media(self, storage_media: StorageMediaType):
        self._storage_media = storage_media
        if storage_media == StorageMediaType.DISK:
            self.base_path = os.environ["FTP_NFS_DIR"]
        else:
            self.base_path = "https://ftp.ebi.ac.uk/pub/ensemblorganisms"
            mirror = os.getenv("FTP_NFS_DIR", "")
            if mirror.startswith(("http://", "https://")):
                self.base_path = mirror

        return self._storage_media

    def locate_file(self, relative_path: str) -> str:
        self.file = os.path.join(self.base_path, relative_path)
        return self.file

    def copy_file(self, target_file: str) -> bool:
        if self.storage_media == StorageMediaType.DISK:
            return utils.copy_file(self.file, target_file)
        elif self.storage_media == StorageMediaType.SERVER:
            raise ValueError("Provide a mounted mirror for discovery")

    def get_species_name(self, genome_uuid: str) -> str:
        scientific_name = self.metadata_client.get_scientific_name(genome_uuid)
        if scientific_name == "" or scientific_name is None:
            raise Exception(
                f"[ERROR] Could not retrieve scientific name for genome uuid - {genome_uuid}"
            )
        scientific_name = scientific_name.replace(" ", "_")
        scientific_name = re.sub("[^a-zA-Z0-9]+", " ", scientific_name)
        scientific_name = re.sub(" +", "_", scientific_name)
        scientific_name = re.sub("^_+|_+$", "", scientific_name)

        return scientific_name

    def get_assembly(self, genome_uuid: str) -> str:
        assembly_accession = self.metadata_client.get_assembly_accession(genome_uuid)
        if assembly_accession == "" or assembly_accession is None:
            raise Exception(
                f"[ERROR] Could not retrieve assembly accession for genome uuid - {genome_uuid}"
            )

        return assembly_accession


# Old FTP File Locators (for backward compatibility)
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
