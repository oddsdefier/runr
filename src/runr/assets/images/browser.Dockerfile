ARG RUNNER_VERSION
FROM ghcr.io/actions/actions-runner:${RUNNER_VERSION}
USER root
# Playwright system libraries; resolve t64/non-t64 names across Ubuntu base releases.
RUN apt-get update -qq \
  && set -- fonts-liberation fonts-noto-color-emoji libcairo2 libdbus-1-3 libdrm2 \
      libfontconfig1 libfreetype6 libgbm1 libnspr4 libnss3 libpango-1.0-0 libx11-6 \
      libxcb1 libxcomposite1 libxdamage1 libxext6 libxfixes3 libxkbcommon0 libxrandr2 zstd \
  && for base in libasound2 libatk-bridge2.0-0 libatk1.0-0 libatspi2.0-0 libcups2 libglib2.0-0; do \
       if apt-cache show "${base}t64" >/dev/null 2>&1; then set -- "$@" "${base}t64"; else set -- "$@" "$base"; fi; \
     done \
  && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends "$@" \
  && rm -rf /var/lib/apt/lists/*
USER runner
