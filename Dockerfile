FROM python:3.12-slim-trixie

ARG connectors=all
ARG MONGODB_TOOLS_VERSION=100.18.0
ARG MONGODB_TOOLS_SHA256_AMD64=a65b3104c87a6a0b9bf15fb748763af8b58c51c60f770e85c885d96cbb28ddda
ARG MONGODB_TOOLS_SHA256_ARM64=6730fa0e6ece67cf2acfa0a97cad42139d25beec404839f375525be2c66905ad

# On arm64, gcc, libc6-dev and libpq-dev build psycopg2-yugabytedb from source, as it has no Linux arm64 wheel. They
# are removed after the last install.
RUN apt-get -qq update \
    && apt-get -qqy --no-install-recommends install \
        apt-utils \
        gettext-base \
        make \
        mbuffer \
        wget \
        tzdata \
    && if [ "$(dpkg --print-architecture)" = "arm64" ]; then \
        apt-get -qqy --no-install-recommends install gcc libc6-dev libpq-dev; \
    fi \
    && rm -rf /var/lib/apt/lists/* \
    && pip install -U --no-cache-dir pip

# MongoDB does not publish Debian 13 ARM64 database tools, so arm64 uses the Ubuntu 24.04 package: its
# dependencies are all in Debian 13, whose glibc is newer.
RUN arch="$(dpkg --print-architecture)" \
    && case "${arch}" in \
        amd64) platform=debian13-x86_64; sha256="${MONGODB_TOOLS_SHA256_AMD64}" ;; \
        arm64) platform=ubuntu2404-arm64; sha256="${MONGODB_TOOLS_SHA256_ARM64}" ;; \
        *) echo "No MongoDB database tools for ${arch}" >&2; exit 1 ;; \
    esac \
    && wget -q \
        "https://fastdl.mongodb.org/tools/db/mongodb-database-tools-${platform}-${MONGODB_TOOLS_VERSION}.deb" \
        -O /tmp/mongodb-database-tools.deb \
    && echo "${sha256}  /tmp/mongodb-database-tools.deb" | sha256sum -c - \
    && apt-get -qq update \
    && apt-get -qqy --no-install-recommends install /tmp/mongodb-database-tools.deb \
    && rm -f /tmp/mongodb-database-tools.deb \
    && rm -rf /var/lib/apt/lists/*

COPY singer-connectors/ /app/singer-connectors/
COPY Makefile /app

RUN --mount=type=cache,target=/root/.cache/pip \
    echo "setup connectors" \
    && cd /app \
    && if [ "$connectors" = "all" ]; then make -j4 -Otarget all_connectors -e pw_acceptlicenses=y; fi \
    && if [ "$connectors" != "all" ] && [ "$connectors" != "none" ] && [ -n "$connectors" ]; then make connectors -e "pw_connector=$connectors" -e pw_acceptlicenses=y; fi

COPY mbuffer.rc /etc/mbuffer.rc
COPY . /app

RUN --mount=type=cache,target=/root/.cache/pip \
    echo "setup pipelinewise" \
    && cd /app \
    && make pipelinewise_no_test_extras -e pw_acceptlicenses=y \
    && make fastsync-yugabyte_no_test_extras -e pw_acceptlicenses=y \
    && ln -s /root/.pipelinewise /app/.pipelinewise \
    && if [ "$(dpkg --print-architecture)" = "arm64" ]; then \
        apt-mark manual libpq5 >/dev/null \
        && apt-get -qqy purge --auto-remove gcc libc6-dev libpq-dev \
        && rm -rf /var/lib/apt/lists/*; \
    fi

ENTRYPOINT ["/app/entrypoint.sh"]
