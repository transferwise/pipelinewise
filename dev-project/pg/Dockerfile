FROM quay.io/debezium/postgres:16-alpine

COPY --chown=postgres:postgres server.crt /var/lib/postgresql/server.crt
COPY --chown=postgres:postgres --chmod=600 server.key /var/lib/postgresql/server.key

# The base image ships decoderbufs and pgoutput but not wal2json, which
# tap-postgres needs for logical decoding, so it is compiled here.
# Disable PGXS LLVM bitcode (with_llvm=no): wal2json is a logical decoding
# output plugin rather than a JIT-inlined SQL function, and skipping bitcode
# avoids pinning Alpine clang/llvm to the base image's PGXS CLANG major.
RUN apk update
RUN apk add --no-cache --virtual .debezium-build-deps gcc git make musl-dev pkgconf \
    && git clone --depth 1 --branch wal2json_2_6 https://github.com/eulerto/wal2json.git \
    && cd /wal2json \
    && make with_llvm=no && make with_llvm=no install \
    && cd / \
    && rm -rf wal2json \
    && apk del .debezium-build-deps

