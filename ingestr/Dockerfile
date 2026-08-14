# ingestr runner.
#
# `pip install ingestr` does not install a Python library. It installs a
# five-file shim that, on first invocation, downloads a compiled CLI binary for
# the current platform from GitHub and verifies it against _checksums.py:
#
#   ingestr: downloading CLI binary v1.1.27 for Linux/arm64 from GitHub;
#            this happens once per version and may take a moment
#
# The download is forced here, at build time, so a run never depends on GitHub
# being reachable and the binary lands in an image layer.
FROM python:3.12-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

ARG INGESTR_VERSION=1.1.27
RUN pip install --no-cache-dir "ingestr==${INGESTR_VERSION}"

# pulls the binary into the image and proves it runs on this architecture
RUN ingestr --version

WORKDIR /app
CMD ["/app/scripts/run.sh"]
