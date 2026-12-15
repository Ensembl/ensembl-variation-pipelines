include { CLINVAR_SYNONYMS } from './workflows/clinvar'
include { DBSNP_SYNONYMS } from './workflows/dbsnp'
include { read_source_config } from '../shared/lib/source_config'

workflow {
    source_config = read_source_config(
        params.source_config, "${projectDir}/.venv/bin/python", ['vcv'], 'synonyms.source_config'
    )
    if (source_config.sources.containsKey('ClinVar')) {
        CLINVAR_SYNONYMS(source_config.sources.ClinVar)
    }
    if (source_config.sources.containsKey('dbSNP')) {
        DBSNP_SYNONYMS(source_config.sources.dbSNP)
    }
}
