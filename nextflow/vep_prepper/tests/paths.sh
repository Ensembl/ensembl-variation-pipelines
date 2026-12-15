#!/usr/bin/env bash
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cd "$tmp"
if nextflow run "$root/main.nf" >missing.log 2>&1; then exit 1; fi
grep -q -- '--outdir' missing.log
if nextflow run "$root/main.nf" --outdir "$tmp/out" >base.log 2>&1; then exit 1; fi
grep -q -- '--base_dir' base.log
mkdir -p "$tmp/in/species/assembly/provider"/{genome,geneset/release}
cd "$tmp/in/species/assembly/provider"
printf '>chr1\nACGT\n' | gzip > genome/unmasked.fa.gz
printf '##gff-version 3\nchr1\ttest\tgene\t1\t4\t.\t+\t.\tID=gene1\n' | gzip > geneset/release/genes.gff3.gz
cd "$tmp"
nextflow run "$root/main.nf" --base_dir "$tmp/in" --outdir "$tmp/out"
test -s out/species/assembly/provider/unmasked.fa.bgz.fai
test -s out/species/assembly/provider/genes.gff3.bgz.csi

src="$tmp/in/species/assembly/provider"
gff="$src/geneset/release/genes.gff3.gz"
fasta="$src/genome/unmasked.fa.gz"
nextflow run "$root/main.nf" --gff_file "$gff" --fasta_file "$fasta" --outdir "$tmp/direct"
printf '%s,%s,sample\n' "$gff" "$fasta" > files.csv
nextflow run "$root/main.nf" --input "$tmp/files.csv" --outdir "$tmp/csv"
for dir in direct csv/sample; do
    test -s "$dir/unmasked.fa.bgz.fai"
    test -s "$dir/genes.gff3.bgz.csi"
done
