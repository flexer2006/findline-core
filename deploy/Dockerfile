# syntax=docker/dockerfile:1

FROM golang:1.27.5-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download && go mod verify

COPY . .

ARG TARGETARCH=amd64

RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 \
    GOOS=linux \
    GOARCH=${TARGETARCH} \
    GOEXPERIMENT=runtimesecret \
    GOTOOLCHAIN=local \
    go build -trimpath -buildvcs=false -ldflags="-s -w" -o /out/findline-server ./cmd/findline-server

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab AS runtime

WORKDIR /

COPY --from=builder --chmod=0555 /out/findline-server /findline-server

ARG OCI_VERSION=dev
ARG OCI_REVISION=unknown
ARG OCI_CREATED=unknown

LABEL org.opencontainers.image.title="findline" \
      org.opencontainers.image.description="Findline audit and operational-event search engine" \
      org.opencontainers.image.source="https://github.com/flexer2006/findline-core" \
      org.opencontainers.image.vendor="Findline Team" \
      org.opencontainers.image.version="${OCI_VERSION}" \
      org.opencontainers.image.revision="${OCI_REVISION}" \
      org.opencontainers.image.created="${OCI_CREATED}"

EXPOSE 10079

USER 65532:65532

ENTRYPOINT ["/findline-server"]
