# The billing engine: cgr-engine and the cgr-billing holder in one image (they run side by side in one pod).
# Built from the repository root: docker build -f billing/Dockerfile .
FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /out/cgr-engine ./cmd/cgr-engine && \
    CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /out/cgr-billing ./cmd/cgr-billing && \
    CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /out/cgr-migrator ./cmd/cgr-migrator

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/cgr-engine /out/cgr-billing /out/cgr-migrator /usr/bin/
COPY billing/engine/production.json /etc/cgrates/cgrates.json
# the StorDB's tables, made once before the engine first starts by cgr-billing -prepare-stordb (README "Postgres")
COPY data/storage/postgres/create_cdrs_tables.sql data/storage/postgres/create_tariffplan_tables.sql \
    billing/engine/postgres.sql /usr/share/cgrates/postgres/
USER 65532:65532
ENTRYPOINT ["/usr/bin/cgr-engine", "-config_path=/etc/cgrates"]
