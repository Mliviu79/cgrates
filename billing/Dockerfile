# The billing engine: cgr-engine and the cgr-billing holder in one image (they run side by side in one pod).
# Built from the repository root: docker build -f billing/Dockerfile .
FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /out/cgr-engine ./cmd/cgr-engine && \
    CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /out/cgr-billing ./cmd/cgr-billing

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/cgr-engine /out/cgr-billing /usr/bin/
COPY billing/engine/production.json /etc/cgrates/cgrates.json
USER nonroot:nonroot
ENTRYPOINT ["/usr/bin/cgr-engine", "-config_path=/etc/cgrates"]
