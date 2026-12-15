FROM rust:1.87.0-bookworm AS build
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends libssl-dev pkg-config \
    && rm -rf /var/lib/apt/lists/*
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY config ./config
ARG ENABLE_KAFKA=true
RUN if [ "$ENABLE_KAFKA" = "true" ]; then \
      cargo build --release --locked --features kafka; \
    else \
      cargo build --release --locked; \
    fi

FROM debian:bookworm-slim
LABEL io.github.hengsti.ingestion-service.check-wal-settled="true"
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 wget \
    && rm -rf /var/lib/apt/lists/* \
    && adduser --disabled-password --gecos '' appuser \
    && mkdir -p /data/wal /data/quarantine \
    && chown appuser:appuser /data/wal /data/quarantine
WORKDIR /app
COPY --from=build /app/target/release/smarthome-ingest /app/smarthome-ingest
COPY --from=build /app/config /app/config
ENV RUST_LOG=info
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD wget -q --spider http://localhost:8085/healthz || exit 1
USER appuser
CMD ["/app/smarthome-ingest"]
