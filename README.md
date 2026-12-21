# hands

**hands** is a standalone agentic harness in Go: one module, one binary, consumable by any orchestrator. It runs the model conversation loop against Anthropic- and OpenAI-compatible wire faces and reports everything as a typed event stream — no opaque agent CLIs, no pid tracking, no stream-dialect parsing, no transcript forensics. Consumers embed it in-process and call `Run` from the top-level [`hands`](hands.go) package over the [`protocol`](protocol) types, or drive the standalone CLI.

- Design: [specs/001-bootstrap.md](specs/001-bootstrap.md)
- Usage: [USAGE.md](USAGE.md)

[![test](https://github.com/daedalus-garage/hands/actions/workflows/test.yml/badge.svg)](https://github.com/daedalus-garage/hands/actions/workflows/test.yml)
[![coverage](coverage.svg)](https://github.com/daedalus-garage/hands/actions/workflows/test.yml)
[![release](https://img.shields.io/github/v/release/daedalus-garage/hands)](https://github.com/daedalus-garage/hands/releases)

## Install

With Go 1.21+ (the toolchain auto-switches to the version `go.mod` asks for):

```sh
go install github.com/daedalus-garage/hands@latest
```

Pin an exact release by tag:

```sh
go install github.com/daedalus-garage/hands@v0.1.0
```
