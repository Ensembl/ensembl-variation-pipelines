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

def local_index_type(vcf) {
  def inputFile = file(vcf, glob: false)
  if (!inputFile.isFile() || inputFile.size() == 0) {
    error "Missing or empty local VCF: ${vcf}"
  }
  def index_type = ['tbi', 'csi'].find { ext ->
    def index = file("${vcf}.${ext}", glob: false)
    index.isFile() && index.size() > 0
  }
  if (!index_type) {
    error "No non-empty TBI or CSI for ${vcf}"
  }
  return index_type
}

process PROCESS_INPUT {
  cache false

  input:
  tuple val(meta), val(vcf)

  output:
  tuple val(metadata), val(vcf), val(index)

  exec:
  def kind = local_index_type(vcf)
  metadata = meta + [index_type: kind]
  index = "${vcf}.${kind}"
}

process DOWNLOAD_VCF {
  cache false

  input:
  tuple val(meta), val(url)

  output:
  tuple val(meta), path('input.vcf.gz'), path('input.vcf.gz.*')

  script:
  def quoted = "'" + url.replace("'", "'\\''") + "'"
  """
  download_vcf.sh ${quoted}
  """
}

workflow STAGE_INPUT {
  take:
  inputs

  main:
  sources = inputs.branch { meta, vcf ->
    remote: meta.file_type == 'remote'
    local: true
  }
  PROCESS_INPUT(sources.local)
  DOWNLOAD_VCF(sources.remote)
  downloaded = DOWNLOAD_VCF.out.map { meta, vcf, idx ->
    tuple(meta + [index_type: idx.extension], vcf.toString(), idx.toString())
  }

  emit:
  PROCESS_INPUT.out.mix(downloaded)
}
