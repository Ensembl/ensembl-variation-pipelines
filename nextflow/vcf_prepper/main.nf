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

include { VCF_PREPPER } from "./workflows/vcf_prepper.nf"

include { PREPARE_GENOME as PREPARE_CONFIGURED_GENOME } from './subworkflows/local/configured_prepare_genome'
include { CONFIGURED_VCF_PREPPER } from './workflows/configured_vcf_prepper'

workflow {
    if (params.help) {
        check_config(params, true)
    } else if (!params.vep_config) {
        WorkflowMain.initialise(workflow, params, log)
        VCF_PREPPER()
    } else {
        if (params.skip_vep && params.skip_tracks && params.skip_stats) {
            error("Nothing to do...")
        }
        check_config(params, false)
        initialise(params)
        options = process_vep_config(params)
        inputs = new groovy.json.JsonSlurper().parse(file(params.input_config, checkIfExists: true))
        if (params.skip_vep || !params.skip_tracks || !params.skip_stats) {
            error("Configured annotation currently requires --skip_tracks 1 --skip_stats 1")
        }
        if (inputs.values().any { it.size() > 1 }) error("Only one source per genome is supported")
        genomes = genome_map_from_input_config(inputs)
        sources = get_vcf_channel_list(inputs, genomes)
        PREPARE_CONFIGURED_GENOME(channel.fromList(genomes.values().toList()), params.version, params.ini_file)
        ready = PREPARE_CONFIGURED_GENOME.out.synonym_file
            .join(PREPARE_CONFIGURED_GENOME.out.chrom_sizes_file, failOnMismatch: true)
            .map { genome, synonyms, sizes -> genome }
        CONFIGURED_VCF_PREPPER(ready, channel.fromList(sources), options)
    }
}

workflow.onComplete {
  // Print summary
  println ( workflow.success ? """
        Workflow summary
        ----------------
        Completed at: ${workflow.complete}
        Duration    : ${workflow.duration}
        Success     : ${workflow.success}
        workDir     : ${workflow.workDir}
        exit status : ${workflow.exitStatus}
        """ : """
        Failed: ${workflow.errorReport}
        exit status : ${workflow.exitStatus}
        """
  )
}

def check_config(params, help) {
    def command = ['python3', "${projectDir}/bin/validate_config.py".toString()]
    if (help) command.add('--help')
    def validator = new ProcessBuilder(command).redirectErrorStream(true).start()
    validator.outputStream.withWriter('UTF-8') { writer ->
        if (!help) {
            def schema = new groovy.json.JsonSlurper().parse(file("${projectDir}/nextflow_schema.json"))
            def values = params.findAll { k, v -> v != null && schema.properties.containsKey(k) }
            writer.write(groovy.json.JsonOutput.toJson(values))
        }
    }
    def message = validator.inputStream.getText('UTF-8')
    if (validator.waitFor() != 0) error("Invalid configured launch - ${message}")
    if (help) println message
}

def initialise(params) {
    if (!params.output_dir) {
        error("Please provide a directory path to create output files e.g. '--output_dir OUTPUT_DIR'")
    }

    if (!params.temp_dir) {
        error("Please provide a directory path to create tmp files e.g. '--temp_dir TMP_DIR'")
    }

    if (!nextflow.Nextflow.file(params.output_dir).exists()) {
        log.warn("output directory path does not exist - ${params.output_dir}, creating ...")
        nextflow.Nextflow.file(params.output_dir).mkdirs()
    }

    if (!nextflow.Nextflow.file(params.temp_dir).exists()) {
        log.warn("tmp directory path does not exist - ${params.temp_dir}, creating ...")
        nextflow.Nextflow.file(params.temp_dir).mkdirs()
    }

    // Create output directory structure
    nextflow.Nextflow.file("${params.output_dir}/api").mkdirs()
    nextflow.Nextflow.file("${params.output_dir}/tracks").mkdirs()
}

def process_vep_config(params) {
    def vep_config = new groovy.json.JsonSlurper().parse(file(params.vep_config, checkIfExists: true))
    def sources = vep_config.annotation_source ?: [:]
    sources.cache = sources.cache ?: [active: false]
    sources.gff = sources.gff ?: [active: false]
    sources.fasta = sources.fasta ?: [active: true]
    vep_config.annotation_source = sources

    if (
            (! vep_config.annotation_source.cache.active)
            && (! vep_config.annotation_source.gff.active)
            && (! params.skip_vep)
    ) {
        error("Both VEP cache and GFF cannot be disabled when --skip_vep is not set")
    }

    if (! vep_config.default_options) {
        log.warn("No default option set for VEP config, VEP job might fail...")
        vep_config.default_options = [:]
    }

    if (! vep_config.plugins) {
        vep_config.plugins = [:]
    }

    if (! vep_config.custom_annotations) {
        vep_config.custom_annotations = [:]
    }

    return vep_config
}

def genome_map_from_input_config(input_config) {
    def genome_meta = [:]

    def genomes = input_config.keySet()
    genomes.each { genome ->
        def source_data = input_config.get(genome)

        source_data.each { source_datum ->
            def genome_uuid = source_datum.genome_uuid
            if (!(genome_uuid ==~ /[A-Za-z0-9_-]+/) || !(genome ==~ /[A-Za-z0-9_.-]+/)) {
                error("Invalid genome identifier for ${genome}")
            }
            genome_meta[genome_uuid] = [:]

            genome_meta[genome_uuid].genome_uuid = genome_uuid
            genome_meta[genome_uuid].genome = genome
            genome_meta[genome_uuid].species = source_datum.species
            genome_meta[genome_uuid].assembly = source_datum.assembly

            def genome_temp_dir = "${params.temp_dir}/${genome_uuid}"
            genome_meta[genome_uuid].genome_temp_dir = genome_temp_dir
            genome_meta[genome_uuid].genome_api_outdir = "${params.output_dir}/api/${genome_uuid}"
            genome_meta[genome_uuid].genome_tracks_outdir = "${params.output_dir}/tracks/${genome_uuid}"

            genome_meta[genome_uuid].synonym_file = "${genome_temp_dir}/${genome}.synonyms"
            genome_meta[genome_uuid].chrom_sizes_file = "${genome_temp_dir}/${genome}.chrom.sizes"
        }
    }

    return genome_meta
}

def get_vcf_channel_list(input_config, genome_map) {
    def ch_vcf_list = []

    def genomes = input_config.keySet()
    genomes.each { genome ->
        def source_data = input_config.get(genome)
        def multiple_source = source_data.size() > 1 ? true : false

        source_data.each { source_datum ->
            def vcf = source_datum.file_location
            if (!vcf || !(source_datum.file_type in ['local', 'remote'])) {
                error("Expected a local or remote file_location for ${genome}")
            }
            def genome_uuid = source_datum.genome_uuid

            def genome_meta = genome_map.get(genome_uuid)

            def file_meta = [:]
            file_meta.source = source_datum.source_name.replace(" ", "_")
            file_meta.file_type = source_datum.file_type
            file_meta.multiple_source = multiple_source

            // replace whitespace and / character which causes issue in file name
            file_meta.source = file_meta.source.replace(" ", "%20")
            file_meta.source = file_meta.source.replace("/", "%2F")

            // if source is MULTIPLE there are multiple sources; they must be listed  in sources field in the input config
            if (file_meta.source == "MULTIPLE") {
                file_meta.sources = source_datum.sources.join(",")
                file_meta.sources = file_meta.sources.replaceAll(" ", "%20")
            }

            if (!(file_meta.source ==~ /[A-Za-z0-9_.%-]+/)) {
                error("Invalid source name: ${file_meta.source}")
            }
            if (ch_vcf_list.any { it[0] == genome_meta && it[1].source.equalsIgnoreCase(file_meta.source) }) {
                error("Duplicate output for ${genome} and ${file_meta.source}")
            }
            ch_vcf_list.add([genome_meta, file_meta, vcf])
        }
    }

    return ch_vcf_list
}
