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

    chromosome_paths = source_settings.inputs.chromosome
    chromosomes = channel.fromList((0..<chromosome_paths.size()).toList())
        .map { index -> tuple(index + 1, file(chromosome_paths[index], checkIfExists: true, glob: false)) }
    assemblies = source_settings.contexts.collect { context -> context.assembly }.unique().sort()
    EXTRACT_DBSNP_CHROMOSOME(chromosomes, assemblies, python_source, python_contents, shared_source, shared_contents)

    evidence = EXTRACT_DBSNP_CHROMOSOME.out.evidence.toSortedList { a, b -> a.name <=> b.name }
    settings = [release: source_settings.release, contexts: source_settings.contexts]
    RESOLVE_DBSNP_SYNONYMS(evidence, settings, python_source, python_contents, shared_source, shared_contents)

    emit:
    results = RESOLVE_DBSNP_SYNONYMS.out.results
}
