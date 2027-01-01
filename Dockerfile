# SPDX-License-Identifier: BUSL-1.1
# Multi-stage production container image for towerd, towerctl, tower (CLI + Studio UI), and metrics_exporter.py.

FROM node:22-bookworm-slim AS ui-builder

WORKDIR /src/cli/ui/web
COPY cli/ui/web/package.json cli/ui/web/package-lock.json ./
RUN npm ci
COPY cli/ui/web/ ./
RUN npm run build

FROM golang:1.24-bookworm AS cli-builder

WORKDIR /src/cli
COPY cli/go.mod ./
COPY cli/ ./
COPY --from=ui-builder /src/cli/ui/dist ./ui/dist
RUN CGO_ENABLED=0 go build -ldflags="-s -w" -o /out/tower ./cmd/tower

FROM ubuntu:24.04 AS builder

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    cmake \
    pkg-config \
    autoconf \
    automake \
    libtool \
    git \
    curl \
    ca-certificates \
    libssl-dev \
    libuv1-dev \
    liburing-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY tools/install_raft.sh /src/tools/install_raft.sh
RUN chmod +x /src/tools/install_raft.sh && /src/tools/install_raft.sh

COPY . /src

RUN PKG_CONFIG_PATH=/usr/local/lib/pkgconfig cmake -S . -B build \
    -DCMAKE_BUILD_TYPE=Release \
    -DTOWER_RAFT=ON \
    && cmake --build build --target towerd towerctl -j"$(nproc)" \
    && strip build/towerd build/towerctl

FROM ubuntu:24.04 AS runtime

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
    libssl3 \
    libuv1 \
    liburing2 \
    python3 \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /usr/local/lib/libraft.so* /usr/local/lib/
COPY --from=builder /src/build/towerd /usr/local/bin/towerd
COPY --from=builder /src/build/towerctl /usr/local/bin/towerctl
COPY --from=cli-builder /out/tower /usr/local/bin/tower
COPY --from=builder /src/tools/metrics_exporter.py /usr/local/bin/metrics_exporter.py

RUN ldconfig \
    && chmod 0755 /usr/local/bin/towerd /usr/local/bin/towerctl /usr/local/bin/tower /usr/local/bin/metrics_exporter.py \
    && groupadd --system towerdb \
    && useradd --system --gid towerdb --home-dir /var/lib/towerdb --shell /usr/sbin/nologin towerdb \
    && mkdir -p /var/lib/towerdb /etc/towerdb \
    && chown -R towerdb:towerdb /var/lib/towerdb /etc/towerdb

USER towerdb
WORKDIR /var/lib/towerdb

# 6380: RESP client, 16380: replication mesh, 17001: Group 0 libraft, 9121: Prometheus exporter, 8080: Studio Web UI
EXPOSE 6380 16380 17001 9121 8080

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
    CMD python3 -c "import os, socket; s = socket.create_connection(('127.0.0.1', int(os.environ.get('TOWER_PORT', '6380'))), 2); s.sendall(b'*1\r\n\$4\r\nPING\r\n'); data = s.recv(16); s.close(); assert data.startswith(b'+PONG')"

ENTRYPOINT ["/usr/local/bin/towerd"]
