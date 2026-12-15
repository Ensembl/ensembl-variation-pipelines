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

"""Tests for the regulatory_gff line in generate_vep_config.py."""

import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

BIN = Path(__file__).resolve().parents[2] / "bin"
sys.path.insert(0, str(BIN))

import generate_vep_config  # noqa: E402

REGULATORY = "Homo_sapiens.GRCh38.regulatory_features.v116.gff3.gz"
MOTIFS = "Homo_sapiens.GRCh38.motif_features.v116.gff3.gz"


class RegulatoryGffTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.dir = Path(self.temp.name)

    def touch(self, *names):
        for name in names:
            (self.dir / name).touch()

    def arg(self, version=116):
        return generate_vep_config.get_regulatory_gff_arg(
            str(self.dir), "homo_sapiens", "GRCh38", version
        )

    def test_regulatory_and_motif_files(self):
        self.touch(REGULATORY, REGULATORY + ".tbi", MOTIFS, MOTIFS + ".tbi")

        self.assertEqual(
            self.arg(),
            f"file={self.dir / REGULATORY},motifs={self.dir / MOTIFS}",
        )

    def test_regulatory_file_only_with_csi(self):
        self.touch(REGULATORY, REGULATORY + ".csi")

        self.assertEqual(self.arg(), f"file={self.dir / REGULATORY}")

    def test_motifs_alone_are_not_used(self):
        self.touch(MOTIFS, MOTIFS + ".tbi")

        self.assertIsNone(self.arg())

    def test_other_release_is_not_used(self):
        self.touch(REGULATORY, REGULATORY + ".tbi")

        self.assertIsNone(self.arg(version=117))

    def test_missing_index_raises(self):
        self.touch(REGULATORY)

        with self.assertRaises(FileNotFoundError):
            self.arg()

    def test_config_has_regulatory_gff_line(self):
        self.touch(REGULATORY, REGULATORY + ".tbi", MOTIFS, MOTIFS + ".tbi")
        (self.dir / "cache/homo_sapiens/116_GRCh38").mkdir(parents=True)
        self.touch("Homo_sapiens.GRCh38.dna.primary_assembly.fa.gz")
        vep_config = self.dir / "vep.ini"

        with mock.patch.multiple(
            generate_vep_config,
            parse_ini=mock.DEFAULT,
            get_db_name=mock.DEFAULT,
            get_plugins=mock.Mock(return_value=[]),
        ):
            generate_vep_config.main([
                "116",
                "homo_sapiens",
                "GRCh38",
                "--division", "EnsemblVertebrates",
                "--vep_config", str(vep_config),
                "--cache_dir", str(self.dir / "cache"),
                "--fasta_dir", str(self.dir),
                "--regulatory_gff_dir", str(self.dir),
                "--use_old_infra",
            ])

        lines = vep_config.read_text().splitlines()
        self.assertIn("regulatory 1", lines)
        self.assertIn(f"cache {self.dir / 'cache'}", lines)
        self.assertIn(
            f"regulatory_gff file={self.dir / REGULATORY},motifs={self.dir / MOTIFS}",
            lines,
        )


if __name__ == "__main__":
    unittest.main()
