# Use the minimum supported Python with cyvcf2 wheels on amd64 and arm64.
ARG PYTHON_IMAGE=python:3.12-slim
FROM ${PYTHON_IMAGE}
RUN apt-get update && apt-get install -y --no-install-recommends \
    bcftools tabix samtools default-mysql-client wget libjson-perl gawk procps \
    && rm -rf /var/lib/apt/lists/*
COPY src/python /build/utils
COPY nextflow/vcf_prepper/LICENSE nextflow/vcf_prepper/NOTICE /opt/vcf-prepper/
COPY nextflow/vcf_prepper/requirements.txt /build/requirements.txt
RUN pip install --no-cache-dir /build/utils -r /build/requirements.txt
COPY nextflow/vcf_prepper/bin /opt/vcf-prepper/bin
ENV PATH="/opt/vcf-prepper/bin:${PATH}"
RUN python -c 'import cyvcf2, Bio, ensembl.variation_utils' && bcftools --version
