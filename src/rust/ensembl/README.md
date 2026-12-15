# Browser track tools

Use `cargo build --release --locked --manifest-path src/rust/ensembl/TOOL/Cargo.toml`
from the repository root. The executable is written to the crate's target/release
directory. Run the vcf_to_bed nf-tests with a native build on PATH in a scratch
checkout in place of the bundled Linux executable. The tests cover short and
symbolic variants and reject symbolic alleles in short-variant mode.


From nextflow/vcf_prepper, run `make track-tools` in a scratch checkout
to install both locked release builds into bin before running nf-test.
The CI job rebuilds them. Use `make track-tools TRACK_BIN=/tmp/tools`
for a separate output directory.
