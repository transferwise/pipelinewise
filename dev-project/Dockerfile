FROM python:3.12-slim-trixie

# Base CLI and database client tools shared across every E2E shard so Buildx
# layer caches hit regardless of whether MongoDB client tools are requested.
RUN set -e \
    && export DEBIAN_FRONTEND=noninteractive \
    && apt-get -o Acquire::Retries=3 update \
    && apt-get -o Acquire::Retries=3 install -y --no-install-recommends \
        wget \
        git \
        gettext-base \
        make \
        mariadb-client \
        mbuffer \
        postgresql-client \
    && rm -rf /var/lib/apt/lists/*

ARG INSTALL_MONGO_TOOLS=1
ARG MONGOSH_VERSION=2.2.9
ARG MONGODB_TOOLS_VERSION=100.18.0
ARG MONGODB_TOOLS_SHA256=a65b3104c87a6a0b9bf15fb748763af8b58c51c60f770e85c885d96cbb28ddda

# Optional MongoDB client tools: installed by default for local dev and MongoDB
# E2E shards; skipped on non-MongoDB CI shards on cold caches.
RUN set -e \
    && if [ "${INSTALL_MONGO_TOOLS}" = "1" ]; then \
        export DEBIAN_FRONTEND=noninteractive \
        && MONGOSH_DEB="mongodb-mongosh_${MONGOSH_VERSION}_amd64.deb" \
        && MONGODB_TOOLS_DEB="mongodb-database-tools-debian13-x86_64-${MONGODB_TOOLS_VERSION}.deb" \
        && apt-get -o Acquire::Retries=3 update \
        && wget --tries=3 --waitretry=5 --retry-connrefused -q -O "/tmp/${MONGOSH_DEB}" \
            "https://downloads.mongodb.com/compass/${MONGOSH_DEB}" \
        && apt-get -o Acquire::Retries=3 install -y --no-install-recommends "/tmp/${MONGOSH_DEB}" \
        && rm -f "/tmp/${MONGOSH_DEB}" \
        && wget --tries=3 --waitretry=5 --retry-connrefused -q -O "/tmp/${MONGODB_TOOLS_DEB}" \
            "https://fastdl.mongodb.org/tools/db/${MONGODB_TOOLS_DEB}" \
        && echo "${MONGODB_TOOLS_SHA256}  /tmp/${MONGODB_TOOLS_DEB}" | sha256sum -c - \
        && apt-get -o Acquire::Retries=3 install -y --no-install-recommends "/tmp/${MONGODB_TOOLS_DEB}" \
        && rm -f "/tmp/${MONGODB_TOOLS_DEB}" \
        && rm -rf /var/lib/apt/lists/*; \
    fi
