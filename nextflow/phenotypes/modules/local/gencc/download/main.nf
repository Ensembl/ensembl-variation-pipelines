process DOWNLOAD_GENCC {
    tag "${meta.id}"
    label 'process_single'

    conda "${moduleDir}/environment.yml"
    container 'curlimages/curl:8.12.1'

    input:
    tuple val(meta), val(input_name), val(url)

    output:
    tuple val(meta), val(input_name), path("${meta.filename}"), eval('cat last_modified.txt'), emit: files
    tuple val("${task.process}"), val('curl'), eval("curl --version | sed -n '1s/^curl \\([^ ]*\\).*/\\1/p'"), emit: versions_curl, topic: versions

    when:
    task.ext.when == null || task.ext.when

    script:
    def args = task.ext.args ?: ''
    def filename = meta.filename
    def url_argument = "'" + url.replace("'", "'\"'\"'") + "'"
    """
    curl ${args} --fail --location --silent --show-error \\
        --retry 3 --retry-delay 10 --retry-all-errors \\
        --dump-header headers.txt --output '${filename}.part' ${url_argument}
    test -s '${filename}.part'
    awk '/^HTTP\\// { version = "" }
         tolower(\$0) ~ /^last-modified:/ {
             version = \$0
             sub(/^[^:]+:[ \\t]*/, "", version)
             sub(/\\r\$/, "", version)
         }
         END { print version }' headers.txt > last_modified.txt
    mv '${filename}.part' '${filename}'
    """

    stub:
    """
    touch '${meta.filename}'
    printf '\\n' > last_modified.txt
    """
}
