FROM rust:1-bookworm AS build
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY assets ./assets
RUN cargo build --release --locked
FROM debian:bookworm-slim AS runtime
COPY --from=build /app/target/release/onecable /usr/local/bin/onecable
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/onecable"]

# Benchmark-only allocators; the release binary is identical in every trial.
FROM runtime AS allocator-lab
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends libjemalloc2 libmimalloc2.0 \
    && mkdir -p /opt/allocators \
    && ln -s "$(find /usr/lib -name libjemalloc.so.2 -print -quit)" /opt/allocators/libjemalloc.so.2 \
    && ln -s "$(find /usr/lib -name libmimalloc.so.2 -print -quit)" /opt/allocators/libmimalloc.so.2 \
    && test -f /opt/allocators/libjemalloc.so.2 \
    && test -f /opt/allocators/libmimalloc.so.2 \
    && rm -rf /var/lib/apt/lists/*
USER 65532:65532

FROM runtime AS final
