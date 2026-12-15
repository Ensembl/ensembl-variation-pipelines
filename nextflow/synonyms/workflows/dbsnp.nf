include { EXTRACT_DBSNP_CHROMOSOME; RESOLVE_DBSNP_SYNONYMS } from '../modules/local/dbsnp/synonyms/main'
include { source_contents } from '../../shared/lib/source_files'

workflow DBSNP_SYNONYMS {
    take:
    source_settings

    main:
    python_source = file("${projectDir}/src", checkIfExists: true)
    shared_source = file("${projectDir}/../shared/src", checkIfExists: true)
    python_contents = source_contents(python_source)
    shared_contents = source_contents(shared_source)

    chromosome_paths = source_settings.contexts.collectMany { context -> context.inputs.chromosome }.unique()
    chromosomes = channel.fromList((0..<chromosome_paths.size()).toList())
        .map { index ->
            def chromosome_path = chromosome_paths[index]
            def assemblies = source_settings.contexts
                .findAll { context -> chromosome_path in context.inputs.chromosome }
                .collect { context -> context.assembly }
                .sort()
            tuple(index + 1, file(chromosome_path, checkIfExists: true, glob: false), assemblies)
        }
    EXTRACT_DBSNP_CHROMOSOME(chromosomes, python_source, python_contents, shared_source, shared_contents)

    evidence = EXTRACT_DBSNP_CHROMOSOME.out.evidence.toSortedList { a, b -> a.name <=> b.name }
    contexts = source_settings.contexts.collect { context ->
        def genome_context = context.findAll { key, value -> key != 'inputs' }
        def evidence_names = context.inputs.chromosome.collect { chromosome_path ->
            "chromosome_evidence_${chromosome_paths.indexOf(chromosome_path) + 1}".toString()
        }
        genome_context + [chromosome_evidence: evidence_names]
    }
    settings = [release: source_settings.release, contexts: contexts]
    RESOLVE_DBSNP_SYNONYMS(evidence, settings, python_source, python_contents, shared_source, shared_contents)

    emit:
    results = RESOLVE_DBSNP_SYNONYMS.out.results
}
