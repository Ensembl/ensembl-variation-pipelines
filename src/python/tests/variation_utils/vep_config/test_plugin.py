import os

import pytest

from ensembl.variation_utils.vep_config import plugin


class TestAbstractClass:
    def test_plugin_args_builder(self):
        with pytest.raises(TypeError) as excinfo:
            plugin.PluginArgsBuilder()
        assert "Can't instantiate abstract class PluginArgsBuilder" in str(
            excinfo.value
        )


class TestPluginBuilderFactory:
    @pytest.fixture()
    def plugin_builder_factory(self):
        return plugin.PluginArgsBuilderFactory()

    def test_defaults(self, plugin_builder_factory):
        assert plugin_builder_factory._builder is None

        builder = plugin_builder_factory.set_builder()
        assert isinstance(builder, plugin.CurrentPluginArgsBuilder)
        assert isinstance(
            plugin_builder_factory._builder, plugin.CurrentPluginArgsBuilder
        )


class TestPluginBuilder:
    @pytest.fixture()
    def plugin_builder(self):
        return plugin.CurrentPluginArgsBuilder()

    def test_default(self, plugin_builder, plugin_data_dir):
        assert isinstance(plugin_builder.matcher, plugin.RepoPluginConfigMatcher)
        assert plugin_builder.species is None
        assert plugin_builder.assembly is None
        assert plugin_builder.version is None
        assert plugin_builder.base_path == os.path.join(
            plugin_data_dir, "grch38/eNone/vep/plugin_data"
        )

    def test_match(self, plugin_builder):
        plugin_builder.species = "homo_sapiens"

        assert plugin_builder.match("CADD")
        assert plugin_builder.match("Downstream")
        assert plugin_builder.match("AlphaMissense")

        assert not plugin_builder.match("NonExisting")

    def test_get_args(self, plugin_builder, plugin_data_dir):
        plugin_builder.species = "homo_sapiens"
        plugin_builder.assembly = "GRCh38"
        plugin_builder.version = 114

        assert plugin_builder.get_args("CADD") == {
            "snv": f"{plugin_data_dir}/grch38/e114/vep/plugin_data/CADD_GRCh38_1.7_whole_genome_SNVs.tsv.gz",
            "indels": f"{plugin_data_dir}/grch38/e114/vep/plugin_data/CADD_GRCh38_1.7_InDels.tsv.gz",
        }


class TestRepoPluginConfigMatcher:
    @pytest.fixture()
    def matcher(self):
        return plugin.RepoPluginConfigMatcher()

    def test_defaults(self, matcher, repo_dir):
        assert matcher.repo_dir == repo_dir
        assert matcher.config_file == os.path.join(
            repo_dir, "VEP_plugins", "plugin_config.txt"
        )

    def test_match(self, matcher):
        species = "homo_sapiens"

        assert matcher.match("CADD", species)
        assert matcher.match("Downstream", species)
        assert matcher.match("AlphaMissense", species)

        assert not matcher.match("NonExisting", species)


def test_plugin_paths_are_independent(monkeypatch, repo_dir):
    monkeypatch.delenv("ENSEMBL_ROOT_DIR")
    builder = plugin.PluginArgsBuilderFactory().set_builder(repo_dir=repo_dir)
    builder.version = 110
    builder.assembly = "GRCh37"
    builder.get_args("AlphaMissense")
    builder.get_args("ClinPred")
    builder.assembly = "GRCh38"
    assert "/grch38/e110/" in builder.base_path


def test_plugin_data_from_runtime_root(tmp_path, monkeypatch):
    monkeypatch.setenv("PLUGIN_DATA_DIR", str(tmp_path))
    builder = plugin.CurrentPluginArgsBuilder("homo_sapiens", "GRCh38", 110)
    assert builder.get_args("Conservation") is None
    with pytest.raises(FileNotFoundError):
        builder.get_args("REVEL")
    for name, key, relative in [
        ("REVEL", "data_file", "REVEL/new_tabbed_revel_grch38.tsv.gz"),
        (
            "Conservation",
            "file",
            "Conservation/gerp_conservation_scores.homo_sapiens.GRCh38.bw",
        ),
    ]:
        data = tmp_path / relative
        data.parent.mkdir()
        data.touch()
        assert builder.get_args(name) == {key: str(data)}


def test_spliceai_requires_both_files(tmp_path, monkeypatch):
    monkeypatch.setenv("PLUGIN_DATA_DIR", str(tmp_path))
    builder = plugin.CurrentPluginArgsBuilder("homo_sapiens", "GRCh38", 110)
    directory = tmp_path / "grch38/e113/vep/plugin_data"
    directory.mkdir(parents=True)
    paths = {
        kind: directory / f"spliceai_scores.masked.{kind}.hg38.vcf.gz"
        for kind in ["snv", "indel"]
    }
    paths["snv"].touch()
    with pytest.raises(FileNotFoundError):
        builder.get_args("SpliceAI")
    paths["indel"].touch()
    assert builder.get_args("SpliceAI") == {k: str(p) for k, p in paths.items()}


def test_required_intact_and_optional_mavedb(tmp_path, monkeypatch):
    monkeypatch.setenv("PLUGIN_DATA_DIR", str(tmp_path))
    builder = plugin.CurrentPluginArgsBuilder("homo_sapiens", "GRCh38", 114)
    directory = tmp_path / "grch38/e114/vep/plugin_data"
    directory.mkdir(parents=True)
    mutations = directory / "mutations.tsv"
    mappings = directory / "mutation_gc_map.txt.gz"
    mutations.touch()
    with pytest.raises(FileNotFoundError, match="mutation_gc_map"):
        builder.get_args("IntAct")
    mappings.touch()
    assert builder.get_args("IntAct") == {
        "mutation_file": str(mutations),
        "mapping_file": str(mappings),
        "pmid": 1,
    }
    assert builder.get_args("MaveDB") is None
    scores = directory / "MaveDB_variants.tsv.gz"
    scores.touch()
    assert builder.get_args("MaveDB") == {
        "file": str(scores),
        "cols": "MaveDB_score:MaveDB_urn",
        "transcript_match": 1,
    }


@pytest.mark.parametrize("name", ["Phenotypes", "AlphaMissense", "ClinPred"])
def test_optional_plugin_missing(tmp_path, monkeypatch, name):
    monkeypatch.setenv("PLUGIN_DATA_DIR", str(tmp_path))
    builder = plugin.CurrentPluginArgsBuilder("homo_sapiens", "GRCh38", 114)
    assert builder.get_args(name) is None
