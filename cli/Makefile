# SPDX-License-Identifier: BUSL-1.1
.PHONY: all ui bin build test clean

OUT ?= ../build/tower

all: build

ui:
	npm --prefix ui/web install
	npm --prefix ui/web run build

bin:
	go build -o $(OUT) ./cmd/tower

build: ui bin

test:
	go test -v ./...

clean:
	rm -f $(OUT)
