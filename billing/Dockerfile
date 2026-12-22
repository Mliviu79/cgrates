# The billing engine. Its holder has an image of its own and runs beside it in one pod.
# Built from the repository root: docker build -f billing/Dockerfile .
FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /out/cgr-engine ./cmd/cgr-engine && \
    CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /out/cgr-migrator ./cmd/cgr-migrator

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/cgr-engine /out/cgr-migrator /usr/bin/
COPY billing/engine/production.json /etc/cgrates/cgrates.json
USER 65532:65532
ENTRYPOINT ["/usr/bin/cgr-engine", "-config_path=/etc/cgrates"]
