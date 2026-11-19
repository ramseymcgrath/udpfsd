# UDPFS v2 (WAN) server, built from this tree. Mirrors the v1 image in
# /app/ps2-udpfs: CGO + libchdr so CHD decompresses on the fly (do not add the
# nochd tag). Build context is this directory; see scripts/deploy-server.sh.
FROM golang:1.26-trixie AS build
ARG VERSION=dev
RUN apt-get update \
    && apt-get install -y --no-install-recommends libchdr-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=1 go build -trimpath \
    -ldflags "-s -w -X main.Version=$VERSION" \
    -o /out/udpfsd ./cmd/udpfsd

FROM debian:trixie-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends libchdr0 \
    && rm -rf /var/lib/apt/lists/* \
    # uid 1000 matches the fleet PUID convention, same as the v1 image.
    && useradd -M -u 1000 -s /usr/sbin/nologin ps2

COPY --from=build /out/udpfsd /usr/local/bin/udpfsd
COPY deploy/entrypoint.sh /usr/local/bin/entrypoint.sh

USER ps2
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
