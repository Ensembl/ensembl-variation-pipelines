FROM python:3.14.0-slim

# Nextflow task metrics use ps.
RUN apt-get update \
    && apt-get install -y --no-install-recommends procps \
    && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir pyarrow==23.0.1
