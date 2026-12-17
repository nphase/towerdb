# SPDX-License-Identifier: BUSL-1.1
# Optional benchmark image. The normal server has no mimalloc dependency.
ARG BASE_IMAGE=towerdb-seastar
FROM ${BASE_IMAGE}
RUN apt-get update -qq && apt-get install -y --no-install-recommends libmimalloc2.0 \
    && rm -rf /var/lib/apt/lists/*
