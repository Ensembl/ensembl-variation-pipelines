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
 
include { VCF_PREPPER } from "./workflows/vcf_prepper.nf"

workflow {
  main:
    if (params.help) {
        check_config(params, true)
    } else {
        WorkflowMain.initialise(workflow, params, log)
        VCF_PREPPER()
    }
}

workflow.onComplete {
  // Print summary
  println ( workflow.success ? """
        Workflow summary
        ----------------
        Completed at: ${workflow.complete}
        Duration    : ${workflow.duration}
        Success     : ${workflow.success}
        workDir     : ${workflow.workDir}
        exit status : ${workflow.exitStatus}
        """ : """
        Failed: ${workflow.errorReport}
        exit status : ${workflow.exitStatus}
        """
  )
}

def check_config(params, help) {
    def command = ['python3', "${projectDir}/bin/validate_config.py".toString()]
    if (help) command.add('--help')
    def validator = new ProcessBuilder(command).redirectErrorStream(true).start()
    validator.outputStream.withWriter('UTF-8') { writer ->
        if (!help) {
            def schema = new groovy.json.JsonSlurper().parse(file("${projectDir}/nextflow_schema.json"))
            def values = params.findAll { k, v -> v != null && schema.properties.containsKey(k) }
            writer.write(groovy.json.JsonOutput.toJson(values))
        }
    }
    def message = validator.inputStream.getText('UTF-8')
    if (validator.waitFor() != 0) error("Invalid configured launch - ${message}")
    if (help) println message
}
