process EXTRACT_CLINVAR_SYNONYMS {
    tag "${meta.id}"
    label 'process_medium'
    cache false

    conda "${moduleDir}/environment.yml"
    container 'ensembl-clinvar-synonyms:0.1.0'

    input:
    tuple val(meta), path(vcv_xml), val(genome_context)
    path python_source, stageAs: 'synonym_src'
    val python_source_contents
    path shared_source, stageAs: 'shared_src'
    val shared_source_contents

    output:
    tuple val(meta), path("${task.ext.prefix ?: meta.id}.variant_synonyms.parquet"), emit: variant_records
    tuple val(meta), path("${task.ext.prefix ?: meta.id}.variant_allele_synonyms.parquet"), emit: allele_records
    tuple val(meta), path("${task.ext.prefix ?: meta.id}.summary.json"), emit: summary
    tuple val(meta), path('rejections.jsonl'), emit: rejections
    tuple val("${task.process}"), val('python'), eval("python --version | sed 's/Python //'"), emit: versions_python, topic: versions
    tuple val("${task.process}"), val('synonyms'), eval("PYTHONPATH=synonym_src python -c 'from synonyms import __version__; print(__version__)'"), emit: versions_consumer, topic: versions
    tuple val("${task.process}"), val('variation_sources'), eval("PYTHONPATH=shared_src python -c 'from variation_sources import __version__; print(__version__)'"), emit: versions_shared, topic: versions

    when:
    task.ext.when == null || task.ext.when

    script:
    def args = task.ext.args ?: ''
    def prefix = task.ext.prefix ?: meta.id
    def context_argument = "'" + groovy.json.JsonOutput.toJson(genome_context).replace("'", "'\"'\"'") + "'"
    """
    PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="${python_source}:${shared_source}" \\
    python -m synonyms.clinvar.extract \\
        ${args} \\
        --vcv-input "${vcv_xml}" \\
        --genome-context ${context_argument} \\
        --variant-records '${prefix}.variant_synonyms.parquet' \\
        --allele-records '${prefix}.variant_allele_synonyms.parquet' \\
        --summary '${prefix}.summary.json'
    """

    stub:
    def prefix = task.ext.prefix ?: meta.id
    def context_argument = "'" + groovy.json.JsonOutput.toJson(genome_context).replace("'", "'\"'\"'") + "'"
    """
    printf '<ClinVarVariationRelease/>\\n' > .stub-vcv.xml
    PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="${python_source}:${shared_source}" \\
    python -m synonyms.clinvar.extract \\
        --vcv-input .stub-vcv.xml \\
        --genome-context ${context_argument} \\
        --variant-records '${prefix}.variant_synonyms.parquet' \\
        --allele-records '${prefix}.variant_allele_synonyms.parquet' \\
        --summary '${prefix}.summary.json'
    """
}
