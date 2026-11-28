FROM rust:1-bookworm AS build
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY assets ./assets
RUN cargo build --release --locked
FROM debian:bookworm-slim
COPY --from=build /app/target/release/onecable /usr/local/bin/onecable
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/onecable"]
