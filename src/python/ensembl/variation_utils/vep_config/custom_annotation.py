import json
import os
import re
from abc import ABC, abstractmethod
from typing import List


def population_path(value):
    """Only expand the documented population data roots."""
    for key in ("VARIATION_DATA_DIR", "CUSTOM_DATA_DIR", "OLD_FTP_NFS_DIR"):
        prefix = "${" + key + "}/"
        if value.startswith(prefix):
            root = os.getenv(key)
            if not root:
                raise ValueError(f"Set {key} or supply a population data file")
            return os.path.join(root, value[len(prefix) :])
    return value


class CustomAnnotationArgsBuilder(ABC):
    @abstractmethod
    def match(self):
        pass

    @abstractmethod
    def get_args(self):
        pass


class FrequencyArgsBuilderFactory:
    def __init__(self):
        self._builder: CustomAnnotationArgsBuilder = None

    def set_builder(self, type: str = "CURRENT") -> CustomAnnotationArgsBuilder:
        if type == "CURRENT":
            self._builder = PopulationDataConfigBuilder()
        return self._builder


class PopulationDataConfigBuilder(CustomAnnotationArgsBuilder):
    def __init__(
        self,
        population_data_file: str = None,
        species: str = None,
        assembly_accession: str = None,
    ) -> None:
        self.population_data_file = population_data_file
        self.species = species
        self.assembly_accession = assembly_accession

    @property
    def population_data_file(self):
        return self._population_data_file

    @population_data_file.setter
    def population_data_file(self, population_data_file: str) -> str:
        self._population_data_file = population_data_file

        if population_data_file is not None:
            with open(self._population_data_file, "r") as file:
                self._population_data = json.load(file)

        return self._population_data_file

    def match(self) -> bool:
        """Set the underlying file locator based on infrastructure type"""
        for species_pattern in self._population_data:
            if re.fullmatch(species_pattern, self.species):
                self.species_pattern = species_pattern
                return True
        return False

    @property
    def requires_accession(self):
        return any(
            "##ASSEMBLY_ACC##" in entry["file_location"]
            for population in self._population_data[self.species_pattern]
            for entry in population["files"]
        )

    def get_args(self) -> List:
        populations = self._population_data[self.species_pattern]

        args = []
        for population in populations:
            for file in population["files"]:
                short_name = file["short_name"]
                file_location = population_path(file["file_location"])
                fields = [
                    field
                    for pop in file["include_fields"]
                    for field in list(pop["fields"].values())
                ]

                if "##ASSEMBLY_ACC##" in file_location:
                    if not self.assembly_accession:
                        raise ValueError(
                            f"Assembly accession required for {short_name}"
                        )
                    file_location = file_location.replace(
                        "##ASSEMBLY_ACC##", self.assembly_accession
                    )

                args.append(
                    {
                        "short_name": short_name,
                        "file": file_location,
                        "format": "vcf",
                        "fields": fields,
                    }
                )

        return args
