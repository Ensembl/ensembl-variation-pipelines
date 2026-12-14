/*
 * See the NOTICE file distributed with this work for additional information
 * regarding copyright ownership.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

use clap::Parser;
use flate2::read::MultiGzDecoder;
use std::{
    collections::HashMap,
    collections::HashSet,
    fs::File,
    io::{BufReader, Write},
    process::exit,
};
use vcf::{VCFError, VCFHeader, VCFReader};

#[derive(Parser, Debug)]
#[command(version)]
struct Args {
    #[arg(short, long, help = "VCF file to convert")]
    vcf: String,
    #[arg(short, long, help = "Output bed file")]
    output: String,
    #[arg(short, long, help = "JSON file with consequence ranks")]
    rank: String,
    #[arg(
        short,
        long,
        help = "JSON file specifying required bed fields with metadata"
    )]
    bed_fields: String,
    #[arg(short, long, help = "VCF contains structural variant")]
    structural_variant: bool,
}

const VARIANTGROUP: [(&str, u8); 45] = [
    ("frameshift_variant", 1),
    ("inframe_deletion", 1),
    ("inframe_insertion", 1),
    ("missense_variant", 1),
    ("protein_altering_variant", 1),
    ("start_lost", 1),
    ("stop_gained", 1),
    ("stop_lost", 1),
    ("splice_acceptor_variant", 2),
    ("splice_donor_5th_base_variant", 2),
    ("splice_donor_region_variant", 2),
    ("splice_donor_variant", 2),
    ("splice_polypyrimidine_tract_variant", 2),
    ("splice_region_variant", 2),
    ("3_prime_UTR_variant", 3),
    ("5_prime_UTR_variant", 3),
    ("coding_sequence_variant", 3),
    ("incomplete_terminal_codon_variant", 3),
    ("intron_variant", 3),
    ("mature_miRNA_variant", 3),
    ("NMD_transcript_variant", 3),
    ("non_coding_transcript_exon_variant", 3),
    ("non_coding_transcript_variant", 3),
    ("start_retained_variant", 3),
    ("stop_retained_variant", 3),
    ("synonymous_variant", 3),
    ("feature_elongation", 3),
    ("feature_truncation", 3),
    ("transcript_ablation", 3),
    ("transcript_amplification", 3),
    ("transcript_fusion", 3),
    ("transcript_translocation", 3),
    ("regulatory_region_variant", 4),
    ("TF_binding_site_variant", 4),
    ("regulatory_region_ablation", 4),
    ("regulatory_region_amplification", 4),
    ("regulatory_region_fusion", 4),
    ("regulatory_region_translocation", 4),
    ("TFBS_ablation", 4),
    ("TFBS_amplification", 4),
    ("TFBS_fusion", 4),
    ("TFBS_translocation", 4),
    ("upstream_gene_variant", 5),
    ("downstream_gene_variant", 5),
    ("intergenic_variant", 5),
];

const SV_VARIANTGROUP: [(&str, u8); 32] = [
    ("Alu_deletion", 11),
    ("Alu_insertion", 13),
    ("HERV_deletion", 11),
    ("HERV_insertion", 13),
    ("LINE1_deletion", 11),
    ("LINE1_insertion", 13),
    ("SVA_deletion", 11),
    ("SVA_insertion", 13),
    ("complex_chromosomal_rearrangement", 15),
    ("complex_structural_alteration", 15),
    ("complex_substitution", 15),
    ("copy_number_gain", 13),
    ("copy_number_loss", 11),
    ("copy_number_variation", 12),
    ("duplication", 13),
    ("chromosome_breakpoint", 15),
    ("interchromosomal_breakpoint", 15),
    ("interchromosomal_translocation", 15),
    ("intrachromosomal_breakpoint", 15),
    ("intrachromosomal_translocation", 15),
    ("inversion", 14),
    ("loss_of_heterozygosity", 11),
    ("mobile_element_deletion", 11),
    ("mobile_element_insertion", 13),
    ("novel_sequence_insertion", 13),
    ("tandem_repeat", 12),
    ("short_tandem_repeat_variation", 12),
    ("tandem_duplication", 13),
    ("translocation", 12),
    ("deletion", 11),
    ("indel", 15),
    ("insertion", 13),
];

struct WritableFields {
    chromosome: bool,
    start: bool,
    end: bool,
    id: bool,
    variety: bool,
    reference: bool,
    alts: bool,
    group: bool,
    severity: bool,
    severity_rank: bool,
    extent: bool,
    short_alt: bool,
}

struct Line {
    chromosome: String,
    start: u64,
    end: u64,
    id: String,
    variety: String,
    reference: String,
    alts: HashSet<String>,
    group: u8,
    severity: String,
    severity_rank: u8,
    extent: u64,
    short_alt: bool,
}

impl Line {
    fn compatible(&self, other: &Line) -> bool {
        self.chromosome == other.chromosome
            && self.id == other.id
            && self.start == other.start
            && self.reference == other.reference
            && self.variety == other.variety
    }

    fn redundant(&self, other: &Line) -> bool {
        self.id == other.id && self.variety != other.variety
    }

    fn merge(&mut self, mut more: Option<Line>, out: &mut File, wfields: &WritableFields) {
        // merge new line if not empty (and a Line instance)
        if let Some(ref mut more) = more {
            if self.compatible(more) {
                self.alts.extend(more.alts.clone());
                if more.severity_rank < self.severity_rank {
                    if more.end > self.end {
                        self.end = more.end;
                        self.variety = more.variety.clone();
                    }
                    self.group = more.group;
                    self.severity = more.severity.to_string();
                    self.severity_rank = more.severity_rank;
                }
                return;
            }

            // if somehow with same rs id we have different variety of variant we skip the later ones
            if self.redundant(more) {
                return;
            }
        }

        // if new Line is not compatible with the current one it is a new variant
        // print out the current line
        if self.alts.len() > 0 {
            let alts = Vec::from_iter(self.alts.clone());
            write!(
                out,
                "{} {} {} {} {} {} {} {}",
                self.chromosome,
                self.start,
                self.end,
                self.id,
                self.variety,
                self.reference,
                alts.join(","),
                self.group
            )
            .unwrap();
            // allowing only 3 configurable fields as I don't wanna write lot
            // of if's - need an efficient way of doing it
            if wfields.severity {
                write!(out, " {}", self.severity).unwrap();
            }
            if wfields.extent {
                write!(out, " {}", self.extent).unwrap();
            }
            if wfields.short_alt {
                write!(out, " {}", self.short_alt).unwrap();
            }
            write!(out, "\n").unwrap();
        }

        // make the new Line as the current one
        if let Some(more) = more {
            *self = more;
        }
    }
}

fn gen_csq_info_idx(header: &VCFHeader) -> HashMap<&str, usize> {
    let csq_info_desc = match header.info("CSQ".as_bytes()) {
        Some(csq_info) => match str::from_utf8(csq_info.description) {
            Ok(desc) => desc,
            Err(_) => {
                println!("[ERROR] cannot parse header to get INFO/CSQ");
                exit(1);
            }
        },
        None => {
            println!("[ERROR] cannot parse header to get INFO/CSQ");
            exit(1);
        }
    };
    let csq_header_idx: HashMap<&str, usize> = match csq_info_desc.split("Format: ").nth(1) {
        Some(csq_headers) => {
            let mut i: usize = 0;
            let mut tmp_csq_header_idx = HashMap::new();
            for header in csq_headers.split("|") {
                tmp_csq_header_idx.insert(header, i);
                i += 1;
            }

            tmp_csq_header_idx
        }
        None => {
            println!("[ERROR] cannot parse header to get INFO/CSQ");
            exit(1);
        }
    };

    return csq_header_idx;
}

fn main() -> Result<(), VCFError> {
    // read cli arguments
    let args = Args::parse();
    let mut reader = VCFReader::new(BufReader::new(MultiGzDecoder::new(File::open(args.vcf)?)))?;
    let mut out = File::create(args.output).unwrap();
    let rank = std::fs::read_to_string(args.rank).unwrap();
    let bed_fields = std::fs::read_to_string(args.bed_fields).unwrap();
    let is_sv = args.structural_variant;

    // generate Hashmap of INFO/CSQ header indexes and retrieve relavant header indexes
    let header = reader.header();
    let csq_header_idx: HashMap<&str, usize> = gen_csq_info_idx(&header);
    let &csqh_conseq_idx = match csq_header_idx.get("Consequence") {
        Some(idx) => idx,
        None => {
            println!("[ERROR] could not determine index of 'Consequence' field from INFO/CSQ");
            exit(1);
        }
    };
    let &csqh_variant_class_idx = match csq_header_idx.get("VARIANT_CLASS") {
        Some(idx) => idx,
        None => {
            println!("[ERROR] could not determine index of 'VARIANT_CLASS' field from INFO/CSQ");
            exit(1);
        }
    };

    // load bed fields json and map it to writable fields
    let bfields = serde_json::from_str::<serde_json::Value>(&bed_fields).unwrap();
    let fields = bfields.get("fields").unwrap();
    let wfields = WritableFields {
        chromosome: fields.get("chromosome").is_some(),
        start: fields.get("start").is_some(),
        end: fields.get("end").is_some(),
        id: fields.get("id").is_some(),
        variety: fields.get("variety").is_some(),
        reference: fields.get("reference").is_some(),
        alts: fields.get("alts").is_some(),
        group: fields.get("group").is_some(),
        severity: fields.get("severity").is_some(),
        severity_rank: fields.get("severity_rank").is_some(),
        extent: fields.get("extent").is_some(),
        short_alt: fields.get("short_alt").is_some(),
    };

    // load consequence ranks hash
    let csq_ranks = { serde_json::from_str::<HashMap<String, String>>(&rank).unwrap() };

    // load variant group hash
    let mut variant_groups = HashMap::new();
    if is_sv {
        for (csq, value) in &SV_VARIANTGROUP {
            variant_groups.insert(csq.to_string(), *value);
        }
    } else {
        for (class, value) in &VARIANTGROUP {
            variant_groups.insert(class.to_string(), *value);
        }
    }

    let mut record = reader.empty_record();
    // dummy initial value for the object to read line from vcf
    // this line is guranteed to not get printed as alt.len == 0
    let mut lines = Line {
        chromosome: "".to_string(),
        start: 1,
        end: 0,
        id: "".to_string(),
        variety: "".to_string(),
        reference: "".to_string(),
        alts: HashSet::new(),
        group: 0,
        severity: "".to_string(),
        severity_rank: 255,
        extent: 0,
        short_alt: false,
    };
    while reader.next_record(&mut record)? {
        // read id:
        let mut multiple_ids = false;
        let ids = record
            .id
            .iter()
            .map(|b| String::from_utf8(b.clone()))
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        // for now - we assume a variant cannot have mutliple ids
        for id in ids.iter() {
            if id.contains(";") {
                multiple_ids = true;
            }
        }
        if multiple_ids {
            println!(
                "[WARNING] Multiple IDs currently not supported - {0}:{1}, skipping",
                String::from_utf8(record.chromosome.to_vec()).unwrap(),
                record.position
            );
            continue;
        }

        // read ref allele:
        let reference = String::from_utf8(record.reference.clone()).unwrap();
        let ref_len = reference.len() as u64;

        // read alt alleles:
        let alts = record
            .alternative
            .iter()
            .map(|a| String::from_utf8(a.clone()))
            .collect::<Result<HashSet<_>, _>>()
            .unwrap();

        // read INFO/CSQ/Consequence:
        let csq = record
            .info(b"CSQ")
            .map(|csqs| {
                csqs.iter()
                    .map(|csq| {
                        let s = String::from_utf8_lossy(csq);
                        s.split("|").nth(csqh_conseq_idx).unwrap_or("").to_string()
                    })
                    .collect::<Vec<String>>()
            })
            .unwrap_or(vec![]);
        // SKIP if csq is empty
        if csq.is_empty() {
            println!(
                "[WARNING] INFO/CSQ empty - {0}:{1}, skipping",
                String::from_utf8(record.chromosome.to_vec()).unwrap(),
                record.position
            );
            continue;
        }

        // INFO/CSQ/VARIANT_CLASS
        let class = record
            .info(b"CSQ")
            .map(|csqs| {
                csqs.iter()
                    .map(|csq| {
                        let s = String::from_utf8_lossy(csq);
                        s.split("|")
                            .nth(csqh_variant_class_idx)
                            .unwrap_or("")
                            .to_string()
                    })
                    .collect::<Vec<String>>()
            })
            .unwrap_or(vec![]);

        // check for symbolic alt
        let mut symbolic_alts = false;
        let mut max_alt_len = 0;
        for alt in alts.iter() {
            if alt.chars().any(|c| {
                c != 'A'
                    && c != 'T'
                    && c != 'C'
                    && c != 'G'
                    && c != 'N'
                    && c != 'a'
                    && c != 't'
                    && c != 'c'
                    && c != 'g'
                    && c != 'n'
            }) {
                symbolic_alts = true;
            }
            if !is_sv && symbolic_alts {
                println!("[ERROR] structural variant detected, but not running in structural variant mode.
                    If you are running this script for structural variant please re-run setting the 4th argument field to 1.");
                exit(1)
            }

            let alt_len = alt.len();
            if alt_len > max_alt_len {
                max_alt_len = alt_len;
            }
        }

        for id in ids.iter() {
            let mut variant_group = 0;
            let mut most_severe_csq = "";
            let mut most_severe_csq_rank = 255;

            /*
             * calculate most severe consequence and variant group of that consequence
             */
            for csq_str in csq.iter() {
                for csq_here in csq_str.split("&") {
                    let csq_rank_here = (*csq_ranks.get(csq_here).unwrap_or(&String::from("0")))
                        .parse::<u8>()
                        .unwrap();
                    if csq_rank_here < most_severe_csq_rank {
                        variant_group = *variant_groups.get(csq_here).unwrap_or(&0);
                        most_severe_csq = csq_here;
                        most_severe_csq_rank = csq_rank_here;
                    }
                }
            }

            /*
             * calculate variant class - we store it as variety
             */
            // variety should always be same for each variant allele - VEP puts variant class at variant level (using Bio::EnsEMBL::Variation::Utils::Sequence::SO_variation_class)
            // if cannot be deduced the default value is - sequence_alteration
            let mut variety = class[0].to_string();

            // if sequence_alteration we check if we can convert it to indel (the condition is that all the variant allele is eiter insertion or deletion or indel)
            if variety.eq(&String::from("sequence_alteration")) && !is_sv {
                let mut convert_sequence_alteration = true;
                for alt in alts.iter() {
                    // note that we are not minimilizing the variant alleles here
                    let calc_variety = match (
                        alt.len() < 2,
                        reference.len() < 2,
                        alt.len() == reference.len(),
                    ) {
                        (true, true, true) => "SNV",
                        (true, false, false) => "deletion",
                        (false, true, false) => "insertion",
                        (false, false, false) => "indel",
                        (false, false, true) => "substitute",
                        _ => todo!(),
                    };

                    // if any of the variant allele is SNV or substitution we will log (because this is not a regular case)
                    // and, keep the variety as sequence_alteration
                    if calc_variety.eq(&String::from("SNV"))
                        || calc_variety.eq(&String::from("substitute"))
                    {
                        println!("[WARNING] sequence_alteration variant ({0} {1}:{2}) contain variant allele of type {3}",
                            id,
                            String::from_utf8(record.chromosome.to_vec()).unwrap(),
                            record.position,
                            calc_variety
                        );

                        convert_sequence_alteration = false;
                        break;
                    }
                }

                if convert_sequence_alteration {
                    variety = "indel".to_string();
                }
            }

            /*
             * calculate positions
             */
            // start position in bed is 0-indexed
            let mut start = record.position - 1;

            // end in bed is exclusive
            let mut end = start + ref_len;
            if variety.eq(&String::from("insertion")) {
                start += 1;
                end = start;
            }

            /*
             * particular calculation for SV
             *  - update variant group and position for SVs
             *  - if non-symbolic set is_sv = false for alt bp < 50
             *  - calculate extent
             */
            let mut extent = 0;
            let mut short_alt = false;

            if is_sv {
                // overwrite variant group to come from variant class instead of consequence
                variant_group = *variant_groups.get(&variety).unwrap_or(&0);

                if !symbolic_alts && max_alt_len < 50 {
                    short_alt = true;
                }

                // check INFO/SVLEN or INFO/END to get the end position
                let svlens = record
                    .info(b"SVLEN")
                    .map(|svlen| {
                        svlen
                            .iter()
                            .map(|svlen| {
                                let s = String::from_utf8_lossy(svlen);
                                let i: i64 = s.parse().unwrap_or(0); // INFO/SVLEN can be negative in old software
                                u64::try_from(i.abs()).unwrap_or(0)
                            })
                            .collect::<Vec<u64>>()
                    })
                    .unwrap_or(vec![]);

                let max_svlen = svlens.iter().max();
                match max_svlen {
                    // in case of INFO/SVLEN=0 or no INFO/SVLEN use INFO/END
                    Some(0) | None => {
                        let info_end: Result<u64, _> = String::from_utf8_lossy(
                            &record.info(b"END").unwrap_or(&vec![vec![]])[0],
                        )
                        .parse();

                        match info_end {
                            Ok(number) => {
                                end = number;
                            }
                            Err(_) => {
                                if symbolic_alts {
                                    println!("[WARNING] Neither SVLEN nor END can be parsed but symbolic alts used - {0}:{1}:{2}, skipping...",
                                        String::from_utf8(record.chromosome.to_vec()).unwrap(),
                                        record.position,
                                        id
                                    );
                                    continue;
                                }
                            }
                        }
                    }
                    Some(number) => {
                        end = start + number;
                    }
                }

                // extend is particulary useful for symbolic alts
                extent = end - start;
                if !symbolic_alts && variety.eq(&String::from("insertion")) {
                    let max_alt = alts.iter().map(|alt| alt.len()).max().unwrap();
                    extent = u64::try_from(max_alt).unwrap() - 1;
                }
                if extent == 0 {
                    println!("[WARNING] Could not calculate extent for structural variant - {0}:{1}:{2}, skipping...",
                            String::from_utf8(record.chromosome.to_vec()).unwrap(),
                            record.position,
                            id
                    );
                    continue;
                }

                // for insertions and breakpoints the variant is on single point
                if variety.ends_with(&String::from("insertion"))
                    || variety.ends_with(&String::from("breakpoint"))
                {
                    start += 1;
                    end = start;
                }
            }

            let more = Line {
                chromosome: String::from_utf8(record.chromosome.to_vec()).unwrap(),
                start: start,
                end: end,
                id: id.to_string(),
                variety: variety,
                reference: reference.clone(),
                alts: alts.clone(),
                group: variant_group,
                severity: most_severe_csq.to_string(),
                severity_rank: most_severe_csq_rank,
                extent: extent,
                short_alt: short_alt,
            };

            lines.merge(Some(more), &mut out, &wfields);
        }
    }

    lines.merge(None, &mut out, &wfields);
    Ok(())
}
