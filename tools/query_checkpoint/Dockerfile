FROM debian:bookworm-slim AS build
RUN apt-get update && apt-get install -y --no-install-recommends \
    cmake ninja-build g++ libsqlite3-dev ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /src
ARG JOBS=3
RUN --mount=type=bind,target=/src --mount=type=tmpfs,target=/objects \
    cmake -S /src -B /objects -G Ninja -DCMAKE_BUILD_TYPE=Release \
    -DDUCKDB_EXPLICIT_VERSION=v2.0.1 -DGIT_COMMIT_HASH=8d78114e90 \
    -DBUILD_QUERY_CHECKPOINT=ON -DBUILD_UNITTESTS=OFF -DENABLE_JEMALLOC=OFF \
    "-DSTATICALLY_LINK_EXTENSIONS=core_functions parquet" && \
    cmake --build /objects --target query_checkpoint -j "${JOBS}" && \
    cp /objects/query_checkpoint /usr/local/bin/query_checkpoint

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates python3 libsqlite3-0 libstdc++6 \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /usr/local/bin/query_checkpoint /usr/local/bin/query_checkpoint
COPY tools/query_checkpoint/checkpoint.py /opt/query_checkpoint/checkpoint.py
ENV CHECKPOINT_WORKER=/usr/local/bin/query_checkpoint
ENV CHECKPOINT_EXTENSION_DIRECTORY=/opt/query_checkpoint/extensions
RUN query_checkpoint --install-ducklake && chmod -R a+rX /opt/query_checkpoint/extensions
ENTRYPOINT ["python3", "/opt/query_checkpoint/checkpoint.py"]
