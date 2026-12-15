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
 
//
// Workflow to run Ensembl Variation vcf prepper Pipeline
// The Goal of this workflow is to process and annotate VCF files and generate related track files for genome browser
//

include { CREATE_RANK_FILE } from "../modules/local/create_rank_file/main.nf"
include { PREPARE_GENOME } from "../subworkflows/local/prepare_genome/main.nf"
include { FORMAT_VCF } from "../modules/local/format_vcf"
include { RUN_VEP } from "../subworkflows/local/run_vep/main.nf"
include { COUNT_VCF_VARIANT } from "../modules/local/count_vcf_variant/main.nf"
include { SPLIT_VCF } from "../subworkflows/local/split_vcf/main.nf"
include { VCF_TO_BED } from "../modules/local/vcf_to_bed/main.nf"
include { CONCAT_BEDS } from "../modules/local/concat_beds/main.nf"
include { BED_TO_BIGBED } from "../modules/local/bed_to_bigbed/main.nf"
include { BED_TO_WIG } from "../modules/local/bed_to_wig/main.nf"
include { WIG_TO_BIGWIG } from "../modules/local/wig_to_bigwig/main.nf"
include { PUBLISH_API } from "../modules/local/publish_api"
include { SUMMARY_STATS } from "../modules/local/summary_stats/main.nf"

def parse_config (config) {
  def input_set = []
  
  config.keySet().each { genome ->
    def source_data = params.config.get(genome)
    def multiple_source = source_data.size() > 1 ? true : false
    source_data.each { source_datum ->
      def vcf = source_datum.file_location
      
      def meta = [:]
      meta.genome = genome
      meta.genome_uuid = source_datum.genome_uuid
      meta.species = source_datum.species
      meta.assembly = source_datum.assembly
      meta.source = source_datum.source_name.replace(" ", "_")
      meta.file_type = source_datum.file_type
      meta.multiple_source = multiple_source

      // replace whitespace and / character which causes issue in file name
      meta.source = meta.source.replace(" ", "%20")
      meta.source = meta.source.replace("/", "%2F")

      // if source is MULTIPLE there are multiple sources; they must be listed  in sources field in the input config
      if (meta.source == "MULTIPLE"){
        meta.sources = source_datum.sources.join(",")
        meta.sources = meta.sources.replaceAll(" ", "%20") // we cannot use whitespace in cmd argument
      }

      meta.release_id = source_datum.release_id ?: params.release_id
      
      meta.file_base_name = file(vcf).simpleName
      meta.file_extensions = file(vcf).name.substring(file(vcf).simpleName.length())

      input_set.add([meta, vcf])
    }  
  }
  
  return input_set
}

workflow VCF_PREPPER {
  if (params.skip_vep && params.skip_tracks && params.skip_stats) {
    exit 0, "Skipping VEP and track file generation, nothing to do ..."
  }

  if (params.use_old_infra && !params.use_vep_cache) {
    exit 0, "Cannot use old infrastructure without VEP cache, please re-run with --use_vep_cache 1."
  }

  // Default params dependent on other args
  if (params.force_create_config) {
    if (params.overwrite_cache == null) {
      params.overwrite_cache = 1
    }
    if (params.overwrite_conservation == null) {
      params.overwrite_conservation = 1
    }
    if (params.overwrite_fasta == null) {
      params.overwrite_fasta = 1
    }
    if (params.overwrite_gff == null) {
      params.overwrite_gff = 1
    }
  }
  else{
    if (params.overwrite_cache == null) {
      params.overwrite_cache = 0
    }
    if (params.overwrite_conservation == null) {
      params.overwrite_conservation = 0
    }
    if (params.overwrite_fasta == null) {
      params.overwrite_fasta = 0
    }
    if (params.overwrite_gff == null) {
      params.overwrite_gff = 0
    }
  }

  def validator = new ProcessBuilder(['python3', "${projectDir}/bin/validate_config.py".toString(),
      params.input_config.toString()]).redirectErrorStream(true).start()
  def message = validator.inputStream.text
  if (validator.waitFor()) error("Invalid input configuration - ${message}")

  def slurper = new groovy.json.JsonSlurper()
  params.config = slurper.parse(new java.io.File(params.input_config))

  input_set = parse_config(params.config)
  ch_input = channel.fromList( input_set )
  
  // setup
  CREATE_RANK_FILE( params.rank_file )
  PREPARE_GENOME( ch_input )
    
  // api files
  if (!params.skip_vep) {
    // pre-process
    FORMAT_VCF(PREPARE_GENOME.out.map { meta, vcf, idx ->
      tuple([synonym_file: meta.synonym_file, chrom_sizes_file: meta.chrom_sizes], meta, vcf, idx)
    })
    RUN_VEP(FORMAT_VCF.out.map { genome, meta, vcf, idx -> tuple(meta, vcf) })

    // post-process
    api_inputs = RUN_VEP.out
  } else {
    api_inputs = PREPARE_GENOME.out
  }
  COUNT_VCF_VARIANT(api_inputs)
  ch_post_api = COUNT_VCF_VARIANT.out
    .filter { meta, vcf, idx, count -> count.toLong() > 0 }
    .map { meta, vcf, idx, count -> tuple(meta, vcf, idx) }

  // track files
  if (!params.skip_tracks) {
    // create bed from VCF
    // TODO: vcf_to_bed maybe faster without SPLIT_VCF - needs benchmarking
    SPLIT_VCF( ch_post_api )
    VCF_TO_BED( CREATE_RANK_FILE.out, SPLIT_VCF.out.map { meta, vcf, idx -> tuple(meta, vcf) } )
    CONCAT_BEDS( VCF_TO_BED.out.groupTuple() )

    // create source tracks
    // TODO: remove symlink creation for focus track when we have multiple source
    BED_TO_BIGBED( CONCAT_BEDS.out )
    BED_TO_WIG( CONCAT_BEDS.out )
    WIG_TO_BIGWIG( BED_TO_WIG.out )
  }

  if (!params.skip_stats) {
    SUMMARY_STATS(ch_post_api)
    PUBLISH_API(SUMMARY_STATS.out)
  } else if (!params.skip_vep) {
    PUBLISH_API(ch_post_api)
  }
}
