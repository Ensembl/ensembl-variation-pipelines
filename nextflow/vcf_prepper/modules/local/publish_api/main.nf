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
