# syntax=docker/dockerfile:1

ARG GO_IMAGE=docker.io/library/golang:1.26
ARG BASE_IMAGE=gcr.io/distroless/static-debian13:nonroot

# FIPS 140-3 (make docker-build-fips): GOFIPS140=v1.0.0 builds against Go's
# certified cryptographic module, which also makes fips140=on the binary's
# default; GODEBUG=fips140=on states it in the image, and BASE_IMAGE is then
# Red Hat UBI 9. The binary is static, so any base with CA certificates works.

# Build stages run on the build platform and cross-compile for the target.
FROM --platform=$BUILDPLATFORM ${GO_IMAGE} AS build
ARG TARGETOS=linux
ARG TARGETARCH=amd64
ARG BUILDARCH=amd64
ARG VERSION=dev
ARG TAILWIND_VERSION=v4.3.3
ARG GOFIPS140=off

RUN case "$BUILDARCH" in \
      amd64) arch=x64 ;; \
      arm64) arch=arm64 ;; \
      *) echo "unsupported build architecture: $BUILDARCH" >&2; exit 1 ;; \
    esac && \
    curl -fsSL -o /usr/local/bin/tailwindcss \
      "https://github.com/tailwindlabs/tailwindcss/releases/download/${TAILWIND_VERSION}/tailwindcss-linux-${arch}" && \
    chmod +x /usr/local/bin/tailwindcss

WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY . .
RUN tailwindcss -i internal/web/styles/app.css -o internal/web/static/css/app.css --minify
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH GOFIPS140=$GOFIPS140 \
    go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/fluxcd-ui ./cmd/fluxcd-ui

FROM ${BASE_IMAGE}
ARG GODEBUG=""
ENV GODEBUG=${GODEBUG}
COPY --from=build /out/fluxcd-ui /fluxcd-ui
USER 65532:65532
EXPOSE 8080 9090
ENTRYPOINT ["/fluxcd-ui"]
