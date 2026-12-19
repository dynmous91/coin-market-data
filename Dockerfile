# The production image: the service and the built page. Build from the project folder.
FROM node:22-bookworm-slim AS page
WORKDIR /web
COPY web/package.json web/package-lock.json ./
RUN npm ci
COPY web/ ./
RUN npm run build

FROM rust:1.89-slim-bookworm AS service
WORKDIR /service
COPY service/ ./
RUN cargo build --release --locked --bin market-data
# The same settings as local runs, except that a container must listen on all of its own addresses.
# compose.yaml decides who can reach them. The checks stop the build if default.toml changes shape.
RUN sed -E \
      -e 's/^(public|private)_addr = "127\.0\.0\.1:/\1_addr = "0.0.0.0:/' \
      -e 's#^static_dir = .*#static_dir = "/app/page"#' \
      config/default.toml > container.toml \
 && test "$(grep -cE '^(public|private)_addr = "0\.0\.0\.0:' container.toml)" = 2 \
 && grep -q '^static_dir = "/app/page"' container.toml

FROM debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 --home-dir /app app \
 && install -d -o app -g app /app/data
WORKDIR /app
COPY --from=service /service/target/release/market-data /usr/local/bin/
COPY --from=service /service/container.toml /app/config.toml
COPY --from=page /web/dist /app/page
ENV CONFIG_FILE=/app/config.toml LOG_FORMAT=json
USER app
# The disk queue: trades that the database has not stored yet. Keep it on a persistent volume.
VOLUME /app/data
EXPOSE 8080 9090
HEALTHCHECK --interval=5s --timeout=3s --start-period=30s --retries=6 \
  CMD curl -fsS http://127.0.0.1:9090/readyz
ENTRYPOINT ["market-data"]
CMD ["serve"]
