#!/usr/bin/env python3

# See the NOTICE file distributed with this work for additional information
# regarding copyright ownership.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import sys
import argparse
import subprocess
import os
import json
import re
import glob

from helper import (
    parse_ini,
    get_db_name,
    get_division,
    get_fasta_species_name,
    get_relative_version,
    Placeholders,
)

CACHE_DIR = "/nfs/production/flicek/ensembl/variation/data/VEP/tabixconverted"
FASTA_DIR = "/nfs/production/flicek/ensembl/variation/data/VEP/fasta"
DEFAULT_REPO_DIR = os.path.join("/hps/software/users/ensembl/variation", os.environ.get("USER"))
PLUGIN_DATA_DIR = "/nfs/production/flicek/ensembl/variation/enseweb-data_tools/grch38/VERSION/vep/plugin_data"
CONSERVATION_DATA_DIR = "/nfs/production/flicek/ensembl/variation/data/Conservation"
SIFT_SPECIES = [
    "homo_sapiens",
    "homo_sapiens_37",
    "felis_catus",
    "gallus_gallus",
    "bos_taurus",
    "canis_lupus_familiaris",
    "capra_hircus",
    "equus_caballus",
    "mus_musculus",
    "sus_scrofa",
    "rattus_norvegicus",
    "ovis_aries",
    "ovis_aries_rambouillet",
    "danio_rerio"
]
POLYPHEN_SPECIES = [
    "homo_sapiens",
    "homo_sapiens_37",
]
PLUGINS = [
    "CADD",
    "REVEL",
    "SpliceAI",
    "Phenotypes",
    "IntAct",
    "AncestralAllele",
    "Conservation",
    "MaveDB",
    "AlphaMissense",
    "Downstream",
    "ClinPred",
]
SV_PLUGINS = [
    "CADD"
]

# regulatory_gff keys, each mapped to the Ensembl regulation file type it reads
REGULATORY_GFF_TYPES = {
    "file": "regulatory_features",
    "motifs": "motif_features",
}


def parse_args(args=None):
    """Parse command-line arguments for VEP configuration generation.

    Args:
        args (list|None): Optional argument list for testing; if None argparse reads sys.argv.

    Returns:
        argparse.Namespace: Parsed arguments.
    """
    parser = argparse.ArgumentParser()

    parser.add_argument(dest="version", type=int, help="Ensembl release version")
    parser.add_argument(dest="species", type=str, help="Species production name")
    parser.add_argument(dest="assembly", type=str, help="Assembly default")
    parser.add_argument(
        "--genome_uuid", dest="genome_uuid", type=str, help="Genome UUID"
    )
    parser.add_argument(
        "--division",
        dest="division",
        type=str,
        required=False,
        help="Ensembl division the species belongs to",
    )
    parser.add_argument(
        "-I",
        "--ini_file",
        dest="ini_file",
        type=str,
        required=False,
        help="full path database configuration file, default - DEFAULT.ini in the same directory.",
    )
    parser.add_argument(
        "--vep_config",
        dest="vep_config",
        type=str,
        required=False,
        help="VEP configuration file, default - <species>_<assembly>.ini in the same directory.",
    )
    parser.add_argument(
        "--cache_dir",
        dest="cache_dir",
        type=str,
        required=False,
        help="VEP cache directory, must be indexed",
    )
    parser.add_argument(
        "--fasta_dir",
        dest="fasta_dir",
        type=str,
        required=False,
        help="Directory containing toplevel FASTA",
    )
    parser.add_argument(
        "--gff_dir",
        dest="gff_dir",
        type=str,
        required=False,
        help="Directory containing GFF file",
    )
    parser.add_argument(
        "--regulatory_gff_dir",
        dest="regulatory_gff_dir",
        type=str,
        required=False,
        help="Directory containing Ensembl regulation GFF3 files",
    )
    parser.add_argument(
        "--conservation_data_dir",
        dest="conservation_data_dir",
        type=str,
        required=False,
        help="Conservation plugin data dir",
    )
    parser.add_argument(
        "--repo_dir",
        dest="repo_dir",
        type=str,
        required=False,
        help="Ensembl repositories directory",
    )
    parser.add_argument(
        "--population_data_file",
        dest="population_data_file",
        type=str,
        required=False,
        help="A JSON file containing population information for all species.",
    )
    parser.add_argument(
        "--structural_variant",
        dest="structural_variant",
        action="store_true",
        help="Run for structural variants",
    )
    parser.add_argument(
        "--use_old_infra",
        dest="use_old_infra",
        action="store_true",
        help="Use old infrastructure to get FASTA file",
    )

    return parser.parse_args(args)


def format_custom_args(
    file: str,
    short_name: str,
    format: str = "vcf",
    type: str = "exact",
    coords: int = 0,
    fields: list = [],
) -> str:
    """Format a custom annotation argument line for VEP.

    Validates that files matching the file pattern exist (supports placeholder, e.g. - ###CHR###)
    and returns a single-line 'custom' configuration for the VEP ini.

    Args:
        file (str): Path or glob pattern for the custom file, may include '###CHR###'.
        short_name (str): Short name for the custom annotation.
        format (str): Format of the custom file (default 'vcf').
        type (str): Matching type (default 'exact').
        coords (int): Whether coordinates are present (default 0).
        fields (list): List of field names to include.

    Returns:
        str: Formatted custom argument line.

    Exits:
        Exits the script if no file match is found.
    """
    check_file_path = file.replace("###CHR###", "*")
    if len(glob.glob(check_file_path)) == 0:
        print(f"[ERROR] Custom annotation file does not exist - {file}. Exiting ...")
        exit(1)

    fields = "%".join(fields)

    custom_line = f"custom file={file},short_name={short_name},format={format},type={type},coords={coords},fields={fields}"

    return custom_line


def get_frequency_args(
    population_data_file: str, species: str, placeholders: dict
) -> list:
    """Construct VEP custom arguments for population frequency resources.

    Parses the provided population JSON and constructs custom lines for each population
    data file.

    Args:
        population_data_file (str): Path to population JSON file.
        species (str): Species production name.
        placeholders (Placeholders): Placeholders instance used to resolve template paths.

    Returns:
        list: List of custom argument strings to include in VEP config.
    """
    with open(population_data_file, "r") as file:
        population_data = json.load(file)

    possible_placeholders = ["ASSEMBLY_ACC"]
    frequencies = []
    for species_patt in population_data:
        if re.fullmatch(species_patt, species):
            for population in population_data[species_patt]:
                for file in population["files"]:
                    short_name = file["short_name"]
                    file_location = file["file_location"]
                    fields = [
                        field
                        for pop in file["include_fields"]
                        for field in list(pop["fields"].values())
                    ]

                    placeholders.source_text = file_location
                    for placeholder in possible_placeholders:
                        placeholders.add_placeholder(placeholder)
                    placeholders.replace()
                    file_location = placeholders.source_text

                    frequencies.append(
                        format_custom_args(
                            short_name=short_name, file=file_location, fields=fields
                        )
                    )

    # Add 1kg population to be included from cache for human GRCh38 and GRCh37
    if species == "homo_sapiens" or species == "homo_sapiens_37":
        frequencies.append("af_1kg 1")

    return frequencies


def check_plugin_files(plugin: str, files: list, exit_rule: str = "exit") -> bool:
    """Verify presence of plugin data files.

    Args:
        plugin (str): Plugin name for logging.
        files (list): List of file paths to check.
        exit_rule (str): 'exit' to raise on missing file, 'skip' to return False.

    Returns:
        bool: True if all files exist, False if skipped due to exit_rule 'skip'.

    Raises:
        FileNotFoundError: If a required file is missing and exit_rule is 'exit'.
    """
    for file in files:
        if not os.path.isfile(file):
            if exit_rule == "skip":
                print(f"[INFO] Cannot get {plugin} data file - {file}. Skipping ...")
                return False

            raise FileNotFoundError(
                f"[ERROR] Cannot get {plugin} data file - {file}. Exiting ..."
            )

    return True


def get_regulatory_gff_arg(
    regulatory_gff_dir: str, species: str, assembly: str, version: int
) -> str:
    """Build the value of the VEP regulatory_gff option.

    Looks for Ensembl regulation GFF3 files named as on the Ensembl FTP site,
    <Species>.<assembly>.<type>.v<version>.gff3.gz.

    Args:
        regulatory_gff_dir (str): Directory containing the regulation GFF3 files.
        species (str): Species production name.
        assembly (str): Assembly name.
        version (int): Ensembl release version.

    Returns:
        str|None: Comma-separated key=value list for regulatory_gff, or None if
            the regulatory features file is absent.

    Raises:
        FileNotFoundError: If a regulation GFF3 file has no tabix index.
    """
    prefix = f"{get_fasta_species_name(species)}.{assembly}"

    files = {}
    for key, file_type in REGULATORY_GFF_TYPES.items():
        file = os.path.join(
            regulatory_gff_dir, f"{prefix}.{file_type}.v{version}.gff3.gz"
        )
        if not os.path.isfile(file):
            print(f"[INFO] Cannot get regulatory GFF file - {file}. Skipping ...")
            continue

        if not (os.path.isfile(file + ".tbi") or os.path.isfile(file + ".csi")):
            raise FileNotFoundError(
                f"[ERROR] No tabix index for regulatory GFF file - {file}. Exiting ..."
            )

        files[key] = file

    # Motifs alone would drop the cache's regulatory features, so require this file
    if "file" not in files:
        return None

    return ",".join(f"{key}={file}" for key, file in files.items())


def get_plugin_args(
    plugin: str,
    version: int,
    species: str,
    assembly: str,
    conservation_data_dir: str = CONSERVATION_DATA_DIR,
    structural_variant: bool = False
) -> str:
    """Return plugin configuration line(s) for the requested plugin.

    The returned string is suitable for inclusion as 'plugin <args>' in the VEP config.
    For some plugins this includes paths to data files.

    Args:
        plugin (str): Plugin key.
        version (int): Ensembl release version.
        species (str): Species production name.
        assembly (str): Assembly name.
        conservation_data_dir (str): Directory containing conservation plugin data.
        structural_variant (str): Structural variant or not.

    Returns:
        str|None: Plugin argument string for inclusion in VEP config, or None to skip plugin.
    """
    plugin_data_dir = PLUGIN_DATA_DIR.replace("VERSION", "e" + str(version))
    if assembly == "GRCh37":
        plugin_data_dir = plugin_data_dir.replace("grch38", "grch37")

    if plugin == "CADD":
        # CADD data only stored from e114
        if version < 114:
            plugin_data_dir = plugin_data_dir.replace(f"{version}", "114")

        if species == "sus_scrofa":
            snv = os.path.join(plugin_data_dir, "ALL_pCADD-PHRED-scores.tsv.gz")
            check_plugin_files(plugin, [snv])

            return f"CADD,{snv}"

        if structural_variant:
            sv = os.path.join(plugin_data_dir, f"CADD_prescored_variants.tsv.gz")
            check_plugin_files(plugin, [sv])

            return f"CADD,{sv}"

        snv = os.path.join(
            plugin_data_dir, f"CADD_{assembly}_1.7_whole_genome_SNVs.tsv.gz"
        )
        indels = os.path.join(plugin_data_dir, f"CADD_{assembly}_1.7_InDels.tsv.gz")
        check_plugin_files(plugin, [snv, indels])

        return f"CADD,{snv},{indels}"

    if plugin == "REVEL":
        data_file = f"/nfs/production/flicek/ensembl/variation/data/REVEL/2021-may/new_tabbed_revel_{assembly.lower()}.tsv.gz"

        check_plugin_files(plugin, [data_file])

        return f"REVEL,{data_file}"

    if plugin == "SpliceAI":
        ucsc_assembly = "hg38" if assembly == "GRCh38" else "hg19"
        snv = os.path.join(
            plugin_data_dir, f"spliceai_scores.masked.snv.{ucsc_assembly}.vcf.gz"
        )
        indels = os.path.join(
            plugin_data_dir, f"spliceai_scores.masked.indel.{ucsc_assembly}.vcf.gz"
        )

        check_plugin_files(plugin, [snv, indels])

        return f"SpliceAI,snv={snv},indel={indels}"

    if plugin == "Phenotypes":
        pl_assembly = f"_{assembly}" if species == "homo_sapiens" else ""
        file = os.path.join(
            plugin_data_dir,
            f"Phenotypes_data_files/Phenotypes.pm_{species}_{version}{pl_assembly}.gvf.gz",
        )

        if not check_plugin_files(plugin, [file], "skip"):
            return None

        return f"Phenotypes,file={file},id_match=1,cols=phenotype&source&id&type&clinvar_clin_sig"

    if plugin == "IntAct":
        mutation_file = os.path.join(plugin_data_dir, "mutations.tsv")
        mapping_file = os.path.join(plugin_data_dir, "mutation_gc_map.txt.gz")

        check_plugin_files(plugin, [mutation_file, mapping_file])

        return (
            f"IntAct,mutation_file={mutation_file},mapping_file={mapping_file},pmid=1"
        )

    if plugin == "AncestralAllele":
        # TMP - 110 datafile has 109 in the file name
        pl_version = "109" if assembly == "GRCh38" else "e75"
        file = os.path.join(
            plugin_data_dir, f"homo_sapiens_ancestor_{assembly}_{pl_version}.fa.gz"
        )

        check_plugin_files(plugin, [file])

        return f"AncestralAllele,{file}"

    if plugin == "Conservation":
        file = os.path.join(
            conservation_data_dir, f"gerp_conservation_scores.{species}.{assembly}.bw"
        )

        if not check_plugin_files(plugin, [file], "skip"):
            return None

        return f"Conservation,{file}"

    if plugin == "MaveDB":
        file = os.path.join(plugin_data_dir, "MaveDB_variants.tsv.gz")

        if not check_plugin_files(plugin, [file], "skip"):
            return None

        return f"MaveDB,file={file},cols=MaveDB_score:MaveDB_urn,transcript_match=1"

    if plugin == "AlphaMissense":
        # Alphamissense do not have data file in e110 directory or below
        if version < 111:
            plugin_data_dir = plugin_data_dir.replace(f"{version}", "111")
        file = os.path.join(plugin_data_dir, "AlphaMissense_hg38.tsv.gz")

        if not check_plugin_files(plugin, [file], "skip"):
            return None

        return f"AlphaMissense,file={file}"

    if plugin == "ClinPred":
        # ClinPred do not have data file in e113 directory or below
        if version < 113:
            plugin_data_dir = plugin_data_dir.replace(f"{version}", "113")
        file_name = (
            "ClinPred_hg38_sorted_tabbed.tsv.gz"
            if assembly == "GRCh38"
            else "ClinPred_tabbed.tsv.gz"
        )
        file = os.path.join(plugin_data_dir, "ClinPred", file_name)

        if not check_plugin_files(plugin, [file], "skip"):
            return None

        return f"ClinPred,file={file}"

    # some plugin do not need any arguments, for example - Downstream plugin
    return plugin


def get_plugin_species(plugin: str, repo_dir: str) -> list:
    """Return list of species supported by a plugin.

    Reads VEP_plugins/plugin_config.txt and returns the 'species' array for the requested plugin.

    Args:
        plugin (str): Plugin key to look up.
        repo_dir (str): Path to the repository containing VEP_plugins.

    Returns:
        list: List of species keys supported by the plugin, or empty list if unspecified.

    Exits:
        Exits the script if the plugin config file cannot be read or parsed.
    """
    plugin_config_file = f"{repo_dir}/VEP_plugins/plugin_config.txt"

    if not os.path.isfile(plugin_config_file):
        print(
            f"[ERROR] Plugin config file does not exist - {plugin_config_file}. Exiting ..."
        )
        exit(1)

    cmd_generate_plugin_config_json = "use JSON;"
    cmd_generate_plugin_config_json += f"open IN, '{plugin_config_file}';"
    cmd_generate_plugin_config_json += "my @content = <IN>;"
    cmd_generate_plugin_config_json += "close IN;"
    cmd_generate_plugin_config_json += (
        "my $VEP_PLUGIN_CONFIG = eval join('', @content);"
    )
    cmd_generate_plugin_config_json += "print encode_json($VEP_PLUGIN_CONFIG);"

    process = subprocess.run(
        ["perl", "-e", cmd_generate_plugin_config_json],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    if process.returncode != 0:
        print(
            f"[ERROR] Cannot read plugin config file - {plugin_config_file}\n{process.stderr.decode()}\nExiting ..."
        )
        exit(1)

    plugin_config_json = json.loads(process.stdout)
    for plugin_config in plugin_config_json["plugins"]:
        if plugin_config["key"] == plugin:
            return plugin_config["species"] if "species" in plugin_config else []

    return []


def get_plugins(
    species: str,
    version: int,
    assembly: str,
    repo_dir: str = DEFAULT_REPO_DIR,
    conservation_data_dir: str = CONSERVATION_DATA_DIR,
    structural_variant: bool = False
) -> list:
    """Assemble plugin argument strings for the species and version.

    Args:
        species (str): Species production name.
        version (int): Ensembl release version.
        assembly (str): Assembly name.
        repo_dir (str): Repository directory.
        conservation_data_dir (str): Conservation plugin data directory.
        structural_variant (str): Structural variant or not.

    Returns:
        list: List of plugin argument strings to include in the VEP config.
    """
    plugin_list = PLUGINS
    if structural_variant:
        plugin_list = SV_PLUGINS
    plugins = []

    for plugin in plugin_list:
        plugin_species = get_plugin_species(plugin, repo_dir)
        if len(plugin_species) == 0 or species in plugin_species:
            plugin_args = get_plugin_args(
                plugin, version, species, assembly, conservation_data_dir, structural_variant
            )
            if plugin_args is not None:
                plugins.append(plugin_args)

    return plugins


def main(args=None):
    """Generate a VEP configuration file for the specified species/version.

    The function parses inputs, discovers available resources/plugins and writes the final
    VEP configuration file.

    Args:
        args (list|None): Optional argument list for testing; if None uses sys.argv.

    Returns:
        None
    """
    args = parse_args(args)

    version = args.version
    species = args.species
    assembly = args.assembly
    genome_uuid = args.genome_uuid or None
    vep_config = args.vep_config or f"{species}_{assembly}.ini"
    ini_file = args.ini_file or "DEFAULT.ini"
    repo_dir = args.repo_dir or DEFAULT_REPO_DIR

    # get species division
    core_server = parse_ini(ini_file, "core")
    core_db = get_db_name(core_server, args.version, species, type="core")
    division = args.division or get_division(core_server, core_db)

    # TMP - until we use fasta from new website infra
    species = "homo_sapiens" if species == "homo_sapiens_37" else species

    if args.cache_dir and args.gff_dir:
        raise Exception(
            "[ERROR] Cannot use both cache and gff at the same time, but both given."
        )

    cache_version = version
    if args.cache_dir:
        cache_dir = args.cache_dir
        cache_version = get_relative_version(version, division)
        genome_cache_dir = os.path.join(
            cache_dir, species, f"{cache_version}_{assembly}"
        )
        if not os.path.exists(genome_cache_dir):
            raise FileNotFoundError(
                f"[ERROR] {genome_cache_dir} directory does not exists, cannot run VEP. Exiting ..."
            )
    elif args.gff_dir:
        gff_dir = args.gff_dir
        gff = os.path.join(gff_dir, "sorted_genes.gff3.gz")
        if not os.path.isfile(gff):
            raise FileNotFoundError(
                f"[ERROR] No valid GFF file found, cannot run VEP. Exiting ..."
            )

    regulatory_gff = None
    if args.regulatory_gff_dir:
        regulatory_gff = get_regulatory_gff_arg(
            args.regulatory_gff_dir, species, assembly, version
        )

    fasta_species_name = get_fasta_species_name(species)
    fasta_dir = args.fasta_dir or FASTA_DIR
    if args.use_old_infra:
        fasta = os.path.join(
            fasta_dir, f"{fasta_species_name}.{assembly}.dna.primary_assembly.fa.gz"
        )
        if not os.path.isfile(fasta):
            fasta = os.path.join(
                fasta_dir, f"{fasta_species_name}.{assembly}.dna.toplevel.fa.gz"
            )
        if not os.path.isfile(fasta):
            raise FileNotFoundError(
                f"[ERROR] No valid FASTA file found, cannot run VEP. Exiting ..."
            )
    else:
        fasta = os.path.join(fasta_dir, "unmasked.fa.gz")
        if not os.path.isfile(fasta):
            raise FileNotFoundError(
                f"[ERROR] No valid FASTA file found, cannot run VEP. Exiting ..."
            )

    conservation_data_dir = args.conservation_data_dir or CONSERVATION_DATA_DIR
    structural_variant = args.structural_variant

    sift = False
    if (species in SIFT_SPECIES or division == "EnsemblPlants") and not structural_variant:
        sift = True

    polyphen = False
    if species in POLYPHEN_SPECIES and not structural_variant:
        polyphen = True

    frequencies = []
    population_data_file = args.population_data_file or ""
    if os.path.isfile(population_data_file):
        placeholders = Placeholders(
            data={
                "genome_uuid": genome_uuid,
                "server": parse_ini(ini_file, "metadata"),
                "metadata_db": "ensembl_genome_metadata",
            }
        )
        frequencies = get_frequency_args(population_data_file, species, placeholders)
    else:
        print(f"[WARNING] Invalid population config file - {population_data_file}")

    plugins = get_plugins(species, version, assembly, repo_dir, conservation_data_dir, structural_variant)

    # write the VEP config file
    with open(vep_config, "w") as file:
        file.write("force_overwrite 1\n")
        if not structural_variant:
            file.write("fork 2\n")
        file.write(f"species {species}\n")
        file.write(f"assembly {assembly}\n")
        file.write(f"fasta {fasta}\n")
        file.write("vcf 1\n")
        file.write("spdi 1\n")
        file.write("regulatory 1\n")
        file.write("pubmed 1\n")
        file.write("var_synonyms 1\n")
        file.write("variant_class 1\n")
        file.write("protein 1\n")
        file.write("transcript_version 1\n")
        file.write("allele_number 1\n")

        # if structural_variant:
        #     file.write("max_sv_size -1\n")

        if species == "homo_sapiens" and assembly == "GRCh38":
            file.write("gencode_primary 1\n")

        if args.cache_dir:
            file.write(f"cache_version {cache_version}\n")
            file.write(f"cache {args.cache_dir}\n")
            file.write("offline 1\n")
        elif args.gff_dir:
            file.write(f"gff {gff}\n")

        # Replaces the cache's regulatory features; in GFF mode it is the only source
        if regulatory_gff:
            file.write(f"regulatory_gff {regulatory_gff}\n")

        if sift:
            file.write(f"sift b\n")
        if polyphen:
            file.write(f"polyphen b\n")
        if frequencies:
            for frequency in frequencies:
                file.write(f"{frequency}\n")

        if plugins:
            file.write(f"dir_plugins {repo_dir}/VEP_plugins\n")

            for plugin in plugins:
                file.write(f"plugin {plugin}\n")


if __name__ == "__main__":
    sys.exit(main())
