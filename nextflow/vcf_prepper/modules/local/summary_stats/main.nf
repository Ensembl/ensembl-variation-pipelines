#!/usr/bin/env nextflow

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

process SUMMARY_STATS {
  memory {((vcf.size() * 1.25 * 1.B) + 2.GB) * task.attempt}

  input:
    tuple val(meta), path(vcf), path(vcf_index)

  output:
    tuple val(meta), path(output_file), path(vcf_index)

  script:
  def species = meta.species
  def assembly = meta.assembly
  def index_type = meta.index_type
  def flag_index = (index_type == "tbi" ? "-t" : "-c")
  output_file =  "UPDATED_SS_" + file(vcf).getName()
  vcf_index = output_file + ".${index_type}"

  if (params.containsKey('population_data_file') && params.population_data_file == "") {
    population_data_file = ""
  }
  else if (params.population_data_file){
    population_data_file = "--population_data_file " + params.population_data_file
  }
  else if (meta.frequency_configured != false && !params.structural_variant && file("${projectDir}/assets/population_data.json").exists()){
    population_data_file = "--population_data_file " + "${projectDir}/assets/population_data.json"
  }
  else {
    population_data_file = ""
  }

  """
  summary_stats.py \
    ${species} \
    ${assembly} \
    ${vcf} \
    -O ${output_file} \
    ${population_data_file}

  bcftools index ${flag_index} ${output_file}
  """
}
