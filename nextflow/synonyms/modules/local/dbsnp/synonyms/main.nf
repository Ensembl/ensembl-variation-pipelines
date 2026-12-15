process EXTRACT_DBSNP_CHROMOSOME {
    tag { chromosome.name }
    label 'process_medium'

    conda "${moduleDir}/../../clinvar/synonyms/environment.yml"
    container 'ensembl-synonyms:0.1.0'

    input:
    tuple val(input_number), path(chromosome)
    val assemblies
    path python_source, stageAs: 'synonym_src'
    val python_source_contents
    path shared_source, stageAs: 'shared_src'
    val shared_source_contents

    output:
    path("chromosome_evidence_${input_number}"), emit: evidence

    script:
    def chromosome_argument = "'" + chromosome.toString().replace("'", "'\"'\"'") + "'"
    """
    PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="${python_source}:${shared_source}" \\
    python -m synonyms.dbsnp.workflow extract \\
        --chromosome ${chromosome_argument} --assemblies ${assemblies.join(' ')} \\
        --output "chromosome_evidence_${input_number}"
    """

    stub:
    """
    python -c "import bz2; bz2.open('stub.json.bz2', 'wb').close()"
    PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="${python_source}:${shared_source}" \\
    python -m synonyms.dbsnp.workflow extract \\
        --chromosome stub.json.bz2 --assemblies ${assemblies.join(' ')} \\
        --output "chromosome_evidence_${input_number}"
    """
}

process RESOLVE_DBSNP_SYNONYMS {
    tag 'dbSNP'
    label 'process_medium'

    conda "${moduleDir}/../../clinvar/synonyms/environment.yml"
    container 'ensembl-synonyms:0.1.0'

    input:
    path evidence
    val settings
    path python_source, stageAs: 'synonym_src'
    val python_source_contents
    path shared_source, stageAs: 'shared_src'
    val shared_source_contents

    output:
    path('dbsnp'), emit: results

    script:
    def evidence_arguments = evidence.collect { "'${it}'" }.join(' ')
    def settings_argument = "'" + groovy.json.JsonOutput.toJson(settings).replace("'", "'\"'\"'") + "'"
    """
    PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="${python_source}:${shared_source}" \\
    python -m synonyms.dbsnp.workflow publish \\
        --evidence ${evidence_arguments} --settings ${settings_argument} --output dbsnp
    """
}
