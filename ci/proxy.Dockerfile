# SPDX-License-Identifier: BUSL-1.1
# Only the disposable proxy timing experiment builds a Lua extension.
ARG BASE_IMAGE=towerdb-allocator
FROM ${BASE_IMAGE}
RUN apt-get update -qq && apt-get install -y --no-install-recommends liblua5.4-dev \
    && rm -rf /var/lib/apt/lists/*
