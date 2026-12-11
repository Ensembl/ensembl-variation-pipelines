include { DOWNLOAD_GENCC } from '../modules/local/gencc/download/main'
include { PARSE_GENCC } from '../modules/local/gencc/parse/main'
include { source_contents } from '../../shared/lib/source_files'

workflow GENCC {
    take:
    source_settings

    main:
    python_source = file("${projectDir}/src", checkIfExists: true)
    shared_source = file("${projectDir}/../shared/src", checkIfExists: true)
    downloads = [
        tuple([id: 'gencc_data', filename: 'gencc_data.tsv'], 'data', 'https://thegencc.org/download/action/submissions-export-tsv?format=new'),
        tuple([id: 'hgnc_complete_set', filename: 'hgnc_complete_set.txt'], 'gene_id_mapping', 'https://storage.googleapis.com/public-download-files/hgnc/tsv/tsv/hgnc_complete_set.txt'),
        tuple([id: 'mondo', filename: 'mondo.obo'], 'mondo', 'https://purl.obolibrary.org/obo/mondo.obo'),
    ].findAll { meta, input_name, url -> source_settings.inputs[input_name] == null }
    if (downloads) {
        DOWNLOAD_GENCC(channel.fromList(downloads))
    }

    gencc_data = source_settings.inputs.data ? channel.value(tuple(file(source_settings.inputs.data, checkIfExists: true), '')) :
        DOWNLOAD_GENCC.out.files.filter { meta, key, input_file, last_modified -> key == 'data' }.map { meta, key, input_file, last_modified -> tuple(input_file, last_modified) }.first()
    hgnc_mapping = source_settings.inputs.gene_id_mapping ? channel.value(file(source_settings.inputs.gene_id_mapping, checkIfExists: true)) :
        DOWNLOAD_GENCC.out.files.filter { meta, key, input_file, last_modified -> key == 'gene_id_mapping' }.map { meta, key, input_file, last_modified -> input_file }.first()
    mondo = source_settings.inputs.mondo ? channel.value(file(source_settings.inputs.mondo, checkIfExists: true)) :
        DOWNLOAD_GENCC.out.files.filter { meta, key, input_file, last_modified -> key == 'mondo' }.map { meta, key, input_file, last_modified -> input_file }.first()

    processing_inputs = channel.fromList(source_settings.contexts)
        .combine(gencc_data)
        .combine(hgnc_mapping)
        .combine(mondo)
        .map { context, data_file, last_modified, gene_id_mapping, mondo_file ->
            def assembly_suffix = context.assembly ? "_${context.assembly}" : ''
            def meta = [id: "gencc_${context.species_production_name}${assembly_suffix}".toString(), source_name: source_settings.source_name] + context
            tuple(meta, data_file, last_modified, gene_id_mapping, mondo_file, context)
        }
    PARSE_GENCC(processing_inputs, channel.value(source_settings.source_name), python_source, source_contents(python_source), shared_source, source_contents(shared_source))

    PARSE_GENCC.out.warnings.subscribe { meta, report ->
        def warning = report.readLines().find { it.startsWith('\tunknown_source_version\t') }
        if (warning) {
            log.warn("GenCC: ${warning.substring('\tunknown_source_version\t'.size())}")
        }
    }

    emit:
    records = PARSE_GENCC.out.records
    warnings = PARSE_GENCC.out.warnings
    rejections = PARSE_GENCC.out.rejections
}
