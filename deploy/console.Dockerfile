FROM node:22-alpine AS web
WORKDIR /web
COPY web/package.json web/package-lock.json ./
RUN npm ci
COPY web/ ./
RUN npm run build

FROM golang:1.25-alpine AS go-build
WORKDIR /src
COPY go.mod go.sum* ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY internal/ internal/
COPY cmd/console/ cmd/console/
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build CGO_ENABLED=0 go build -p 2 -trimpath -o /out/console ./cmd/console

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=web /web/dist /srv/console
COPY --from=go-build /out/console /usr/local/bin/console
USER nonroot:nonroot
ENV CONSOLE_STATIC_DIR=/srv/console
ENTRYPOINT ["/usr/local/bin/console"]
