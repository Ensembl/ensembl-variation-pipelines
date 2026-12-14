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

include { STAGE_FILE } from '../../modules/local/stage_file'
include { FORMAT_VCF } from '../../modules/local/format_vcf'
include { GENERATE_VEP_CONFIG } from '../../subworkflows/local/generate_vep_config'
include { RUN_VEP } from '../../subworkflows/local/run_vep'
include { COUNT_VCF_VARIANT } from '../../modules/local/count_vcf_variant'
include { SUMMARY_STATS } from '../../modules/local/summary_stats'
include { SPLIT_VCF } from '../../subworkflows/local/split_vcf'
include { VCF_TO_BED } from '../../modules/local/vcf_to_bed'
include { CONCAT_BEDS } from '../../modules/local/concat_beds'
include { BED_TO_BIGBED } from '../../modules/local/bed_to_bigbed'
include { BED_TO_WIG } from '../../modules/local/bed_to_wig'
include { WIG_TO_BIGWIG } from '../../modules/local/wig_to_bigwig'

process PUBLISH_API {
    publishDir { meta.genome_api_outdir }, mode: 'copy', overwrite: true

    input:
    tuple val(meta), path(vcf, stageAs: 'data/*'), path(idx, stageAs: 'index/*')

    output:
    tuple val(meta), path("${name}"), path("${name}.${meta.index_type}")

    script:
    name = meta.multiple_source ? "variation_${meta.source}.vcf.gz" : "variation.vcf.gz"
    """
    cp -L "${vcf}" "${name}"
    cp -L "${idx}" "${name}.${meta.index_type}"
    """
}

workflow CONFIGURED_VCF_PREPPER {
    take:
    genomes
    inputs
    config

    main:
    STAGE_FILE(inputs)
    // Wait for both generated files. Each genome can have several input sources.
    staged = STAGE_FILE.out.combine(genomes.map { genome -> tuple(genome, true) }, by: 0)
        .map { genome, source, vcf, idx, ready -> tuple(genome, source, vcf, idx) }
    if (!params.skip_vep) {
        FORMAT_VCF(staged)
        GENERATE_VEP_CONFIG(
            genomes, config.annotation_source.fasta, config.annotation_source.gff,
            config.annotation_source.cache, config.default_options, config.plugins,
            config.custom_annotations, params.ini_file, params.version, params.release_id,
            params.repo_dir, params.population_data_file ?: "${projectDir}/assets/population_data.json"
        )
        // Adapt to the basename-keyed VEP interface used by RUN_VEP.
        vep_inputs = FORMAT_VCF.out.combine(GENERATE_VEP_CONFIG.out, by: 0)
            .map { genome, source, vcf, index, ini ->
                def meta = genome + source + [
                    chrom_sizes: genome.chrom_sizes_file,
                    index_type: 'csi',
                    frequency_configured: !!config.custom_annotations.conf,
                    file_base_name: "${genome.genome_uuid}-${source.source}",
                    vep_config: ini.toString()
                ]
                tuple(meta, vcf)
            }
        RUN_VEP(vep_inputs)
        annotated = RUN_VEP.out
    } else {
        annotated = staged.map { genome, source, vcf, index ->
            tuple(genome + source + [chrom_sizes: genome.chrom_sizes_file,
                index_type: index.extension], vcf, index)
        }
    }

    COUNT_VCF_VARIANT(annotated)
    nonempty = COUNT_VCF_VARIANT.out
        .filter { meta, vcf, index, count -> count.toLong() > 0 }
        .map { meta, vcf, index, count -> tuple(meta, vcf, index) }

    if (!params.skip_tracks) {
        SPLIT_VCF(nonempty)
        VCF_TO_BED(file(params.rank_file, checkIfExists: true), SPLIT_VCF.out.map { meta, vcf, index -> tuple(meta, vcf) })
        CONCAT_BEDS(VCF_TO_BED.out.groupTuple())
        BED_TO_BIGBED(CONCAT_BEDS.out)
        BED_TO_WIG(CONCAT_BEDS.out)
        WIG_TO_BIGWIG(BED_TO_WIG.out)
    }
    // Publishing copies leaves the work files available to track tasks and -resume.
    if (!params.skip_stats) {
        SUMMARY_STATS(nonempty)
        PUBLISH_API(SUMMARY_STATS.out)
    } else if (!params.skip_vep) {
        PUBLISH_API(nonempty)
    }
}
