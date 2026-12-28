ARG RUNNER_VERSION
FROM ghcr.io/actions/actions-runner:${RUNNER_VERSION}
USER root
RUN apt-get -qq update \
  && DEBIAN_FRONTEND=noninteractive apt-get install -yqq --no-install-recommends \
    zstd jq ripgrep libatomic1 \
  && rm -rf /var/lib/apt/lists/*
USER runner
