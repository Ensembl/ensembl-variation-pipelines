import os

from ensembl.variation_utils import file_utils


class TestFileUtils:
    def test_bgzip(self, data_dir):
        file = os.path.join(data_dir, "test.vcf.bgz")

        assert file_utils.is_bgzip(file)

    def test_not_bgzip(self, data_dir):
        file = os.path.join(data_dir, "test.vcf.gz")

        assert not file_utils.is_bgzip(file)


def test_compression_round_trip(tmp_path):
    path = tmp_path / "ref.fa"
    path.write_text(">chr1\nACGT\n")
    compressed = file_utils.bgzip_file(str(path))
    assert file_utils.is_bgzip(compressed)
    assert file_utils.ungzip_file(compressed) == str(path)
    assert path.read_text() == ">chr1\nACGT\n"
