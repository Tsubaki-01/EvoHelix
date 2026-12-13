ARG RUNTIME_IMAGE=gcr.io/distroless/static-debian12:nonroot
FROM golang:1.25-alpine AS build
WORKDIR /src
ARG GOPROXY
ARG GOSUMDB
COPY go.mod go.sum* ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY internal/ internal/
COPY cmd/ cmd/
COPY test/ test/
ARG COMMAND
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build CGO_ENABLED=0 go build -p 2 -trimpath -o /out/service ./cmd/${COMMAND}

RUN mkdir -p /out/tmp/evohelix/wal

FROM ${RUNTIME_IMAGE}
COPY --from=build --chown=65532:65532 /out/tmp/ /tmp/
COPY --from=build /out/service /usr/local/bin/service
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/service"]
