// Use the shared Python validator from the caller's environment.
def read_source_config(config_path, python_executable, clinvar_inputs = ['rcv', 'vcv'],
                       loader_module = 'variation_sources.source_config') {
    def config_file = file(config_path, checkIfExists: true).toAbsolutePath()
    def command = [python_executable.toString(), '-c',
                   'import importlib, json, sys; loader = importlib.import_module(sys.argv[1]); print(json.dumps(loader.load_source_config(sys.argv[2], clinvar_inputs=sys.argv[3:])))',
                   loader_module, config_file.toString()] + clinvar_inputs
    def output = new StringBuilder()
    def errors = new StringBuilder()
    def validation = command.execute()
    validation.waitForProcessOutput(output, errors)
    if (validation.exitValue() != 0) {
        error(errors.toString().trim())
    }
    return new groovy.json.JsonSlurper().parseText(output.toString())
}
