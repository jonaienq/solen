# syntax=docker/dockerfile:1
FROM debian:trixie-slim AS builder

ARG BLOOD_VERSION=0.0.25
ARG TARGETARCH

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates curl clang lld git libssl-dev \
    && rm -rf /var/lib/apt/lists/*

RUN set -eu; \
    case "${TARGETARCH}" in \
      amd64) host=linux-x86_64 ;; \
      arm64) host=linux-arm64 ;; \
      *) echo "Unsupported arch: ${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    archive="blood-${BLOOD_VERSION}-${host}.tar.gz"; \
    base="https://github.com/anomalyco/blood/releases/download/v${BLOOD_VERSION}"; \
    curl -fsSL "${base}/${archive}" -o "/tmp/${archive}"; \
    curl -fsSL "${base}/SHA256SUMS.txt" -o /tmp/SHA256SUMS.txt; \
    (cd /tmp && grep "  ${archive}\$" SHA256SUMS.txt | sha256sum -c -); \
    mkdir -p /opt/blood; \
    tar -xzf "/tmp/${archive}" -C /opt/blood; \
    rm -f "/tmp/${archive}" /tmp/SHA256SUMS.txt

ENV PATH="/opt/blood:${PATH}"
ENV BLOOD_CC="clang"

WORKDIR /src
COPY package.blood package.lock ./
RUN blood pkg fetch
COPY src ./src
RUN mkdir -p /out && blood build solen_operator.main -o /out/solen-operator --opt 3 --lto thin

FROM debian:trixie-slim AS runtime

LABEL org.opencontainers.image.title="solen-operator" \
      org.opencontainers.image.description="Kubernetes Operator for Solen active-active Multi-VSR+ clusters and backups" \
      org.opencontainers.image.source="https://github.com/jonaienq/solen" \
      org.opencontainers.image.licenses="MIT"

RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3t64 \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd -r -g 10001 solen \
    && useradd -r -u 10001 -g 10001 -s /usr/sbin/nologin -d /nonexistent solen

COPY --from=builder /out/solen-operator /usr/local/bin/solen-operator

USER 10001:10001

EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/solen-operator"]
