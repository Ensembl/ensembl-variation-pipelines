#!/usr/bin/env bash
# Install bgzip and tabix from HTSlib, then build the requested tools against it.
set -euo pipefail
: "${HTSLIB_VERSION:?Set HTSLIB_VERSION}"

sudo apt-get update
sudo apt-get install -y \
  build-essential \
  zlib1g-dev \
  libbz2-dev \
  liblzma-dev \
  libcurl4-openssl-dev \
  libncurses-dev \
  libssl-dev

# Keep the source tree here for the VCF job to build Bio::DB::HTS against.
wget -q "https://github.com/samtools/htslib/releases/download/${HTSLIB_VERSION}/htslib-${HTSLIB_VERSION}.tar.bz2"
tar -xjf "htslib-${HTSLIB_VERSION}.tar.bz2"
(
  cd "htslib-${HTSLIB_VERSION}"
  ./configure --prefix=/usr/local
  make -j"$(nproc)"
  sudo make install
)
sudo ldconfig

for tool in "$@"; do
  wget -q "https://github.com/samtools/${tool}/releases/download/${HTSLIB_VERSION}/${tool}-${HTSLIB_VERSION}.tar.bz2"
  tar -xjf "${tool}-${HTSLIB_VERSION}.tar.bz2"
  (
    cd "${tool}-${HTSLIB_VERSION}"
    ./configure --prefix=/usr/local --with-htslib=/usr/local
    make -j"$(nproc)"
    sudo make install
  )
  "${tool}" --version | grep -Fx "Using htslib ${HTSLIB_VERSION}"
done
echo /usr/local/bin >> "$GITHUB_PATH"
