# syntax=docker/dockerfile:1

ARG BUILDPLATFORM
FROM --platform=$BUILDPLATFORM golang:1.27.5-alpine@sha256:116c17d8c68fa18fe4d06e6701246279c4640780f2b45d91282fa33b3bc8e3b1 AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download && go mod verify

COPY . .

ARG TARGETOS
ARG TARGETARCH

RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 \
    GOOS=${TARGETOS:-linux} \
    GOARCH=${TARGETARCH:-amd64} \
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
      org.opencontainers.image.description="Findline high-assurance audit and operational-event search engine" \
      org.opencontainers.image.source="https://github.com/flexer2006/findline-core" \
      org.opencontainers.image.vendor="Findline Team" \
      org.opencontainers.image.version="${OCI_VERSION}" \
      org.opencontainers.image.revision="${OCI_REVISION}" \
      org.opencontainers.image.created="${OCI_CREATED}"

EXPOSE 10079

USER 65532:65532

ENTRYPOINT ["/findline-server"]
