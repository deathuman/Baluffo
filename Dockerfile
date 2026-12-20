# syntax=docker/dockerfile:1.7

FROM node:25.8-slim AS container-frontend

WORKDIR /app

COPY package.json package-lock.json ./
RUN npm ci --ignore-scripts

COPY admin.html jobs.html saved.html ./
COPY frontend ./frontend
COPY probes ./probes
COPY scripts/build_container_frontend.mjs ./scripts/build_container_frontend.mjs
RUN npm run build:container-frontend -- --out-dir /container-frontend

FROM python:3.13-slim

# ponytail: glibc arena fragmentation pins RSS at cgroup ceilings under
# concurrent fetch workloads — freed pages stay resident because glibc's
# auto-trim only fires on fully-free arena tops. jemalloc's background
# purger returns dirty/muzzy pages after a 1 s decay, keeping RSS close to
# the live heap. MMAP_THRESHOLD forces large transient buffers (HTML bodies,
# parse trees) through mmap for immediate OS reclamation on free.
# Playwright's bundled driver links libatomic.so.1 from Playwright 1.65 on, and
# `playwright install --with-deps` starts that driver before it can install its
# own dependencies. Without the library the layer exits 127 ("libatomic.so.1:
# cannot open shared object file") and no image is built, which is why every
# container build since the 2026-12-03 dependency bump failed.
# The jemalloc library lives under an arch-specific directory
# (`/usr/lib/x86_64-linux-gnu` vs `/usr/lib/aarch64-linux-gnu`) and the image is
# built for both, so resolve it from the package and link it at a stable path. A
# hardcoded path leaves the arm64 image pointing at a file that does not exist,
# where LD_PRELOAD only warns and the process quietly runs glibc.
RUN apt-get update \
    && apt-get install -y --no-install-recommends libatomic1 libjemalloc2 \
    && jemalloc="$(dpkg -L libjemalloc2 | grep -E '/libjemalloc\.so\.2$' | head -n1)" \
    && test -n "$jemalloc" \
    && ln -sf "$jemalloc" /usr/lib/libjemalloc.so.2 \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    BALUFFO_DATA_DIR=/data \
    BALUFFO_CONTAINER_HOST=0.0.0.0 \
    BALUFFO_CONTAINER_PORT=8080 \
    BALUFFO_AVAILABILITY_DIRECT_ENFORCE=1 \
    PLAYWRIGHT_BROWSERS_PATH=/ms-playwright \
    LD_PRELOAD=/usr/lib/libjemalloc.so.2 \
    MALLOC_CONF=background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:1000 \
    MALLOC_MMAP_THRESHOLD_=65536 \
    MALLOC_TRIM_THRESHOLD_=65536

WORKDIR /app

ARG BALUFFO_CONTAINER_REQUIRE_SYNC_CONFIG=false
# Deliberately no default: an unstamped build must stay empty so
# ``src/build_info.py`` can fall back to the packaged stamp instead of
# reporting a placeholder as though it were the real commit.
ARG BALUFFO_BUILD_COMMIT
ARG BALUFFO_BUILT_AT
ENV BALUFFO_BUILD_COMMIT=$BALUFFO_BUILD_COMMIT \
    BALUFFO_BUILT_AT=$BALUFFO_BUILT_AT

COPY requirements-lock.txt ./
RUN python -m pip install --no-cache-dir --upgrade pip \
    && python -m pip install --no-cache-dir -r requirements-lock.txt \
    && python -m playwright install --with-deps chromium \
    && chmod -R a+rX /ms-playwright

COPY . .
COPY --from=container-frontend /container-frontend ./.container-frontend

RUN --mount=type=secret,id=BALUFFO_SYNC_BUILD_APP_ID,required=false \
    --mount=type=secret,id=BALUFFO_SYNC_BUILD_INSTALLATION_ID,required=false \
    --mount=type=secret,id=BALUFFO_SYNC_BUILD_REPO,required=false \
    --mount=type=secret,id=BALUFFO_SYNC_BUILD_PRIVATE_KEY_PEM,required=false \
    --mount=type=secret,id=BALUFFO_SYNC_BUILD_BRANCH,required=false \
    --mount=type=secret,id=BALUFFO_SYNC_BUILD_PATH,required=false \
    --mount=type=secret,id=BALUFFO_SYNC_BUILD_ALLOWED_REPO,required=false \
    --mount=type=secret,id=BALUFFO_SYNC_BUILD_ALLOWED_BRANCH,required=false \
    --mount=type=secret,id=BALUFFO_SYNC_BUILD_ALLOWED_PATH_PREFIX,required=false \
    --mount=type=secret,id=BALUFFO_SYNC_BUILD_KEY_DERIVATION,required=false \
    --mount=type=secret,id=BALUFFO_SYNC_BUILD_PASSPHRASE_ENV,required=false \
    --mount=type=secret,id=BALUFFO_SYNC_BUILD_EMBEDDED_KEY_HINT,required=false \
    --mount=type=secret,id=BALUFFO_SYNC_BUILD_EMBEDDED_KEY_VERSION,required=false \
    --mount=type=secret,id=BALUFFO_SYNC_BUILD_KEY_SALT,required=false \
    if [ "$BALUFFO_CONTAINER_REQUIRE_SYNC_CONFIG" = "true" ]; then \
      python scripts/build_container_sync_config.py --require; \
    else \
      python scripts/build_container_sync_config.py; \
    fi

RUN groupadd --gid 1000 baluffo \
    && useradd --uid 1000 --gid baluffo --create-home --shell /usr/sbin/nologin baluffo \
    && mkdir -p /data \
    && chown -R baluffo:baluffo /data

EXPOSE 8080
VOLUME ["/data"]

HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 \
  CMD python -c "from urllib.request import urlopen; import sys; sys.exit(0 if urlopen('http://127.0.0.1:8080/app/ready', timeout=3).status == 200 else 1)"

CMD ["python", "-m", "src.container_entrypoint", "--host", "0.0.0.0", "--port", "8080", "--data-dir", "/data", "--log-format", "jsonl"]
