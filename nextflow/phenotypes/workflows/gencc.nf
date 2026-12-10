include { PARSE_GENCC } from '../modules/local/gencc/parse/main'
include { source_contents } from '../../shared/lib/source_files'

workflow GENCC {
    take:
    source_settings

    main:
    python_source = file("${projectDir}/src", checkIfExists: true)
    shared_source = file("${projectDir}/../shared/src", checkIfExists: true)
    data_file = file(source_settings.inputs.data, checkIfExists: true)
    gene_id_mapping = file(source_settings.inputs.gene_id_mapping, checkIfExists: true)
    mondo = file(source_settings.inputs.mondo, checkIfExists: true)
    log.warn("GenCC: source version unavailable for ${data_file.name}. Recording source_version=null and retaining the input checksum.")

    processing_inputs = channel.fromList(source_settings.contexts)
        .map { context ->
            def assembly_suffix = context.assembly ? "_${context.assembly}" : ''
            def meta = [id: "gencc_${context.species_production_name}${assembly_suffix}".toString(), source_name: source_settings.source_name] + context
            tuple(meta, data_file, gene_id_mapping, mondo, context)
        }
    PARSE_GENCC(processing_inputs, channel.value(source_settings.source_name), python_source, source_contents(python_source), shared_source, source_contents(shared_source))

    emit:
    records = PARSE_GENCC.out.records
    warnings = PARSE_GENCC.out.warnings
    rejections = PARSE_GENCC.out.rejections
}
