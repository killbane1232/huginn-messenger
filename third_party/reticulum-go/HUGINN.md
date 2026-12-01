# Pinned native Reticulum-Go snapshot

Source: https://github.com/Quad4-Software/Reticulum-Go
Canonical module: git.quad4.io/reticulum/Reticulum-Go
Commit: de8050d9c42b6b8c06095315f880981027ee8086
Version: v1.6.2-0.20261127101334-de8050d9c42b

Only pkg/, internal/, go.mod, go.sum and LICENSE are copied. CLI, examples,
Python interoperability harnesses outside these directories and nested vendor
are not needed by the embedded library.

Local change: TCPClientInterface.Start must not start a second readLoop when
construction already connected. onConnected already owns that reader. Two
readers split HDLC frames and race on the shared buffer, intermittently
stalling multi-hop RPC/Resources. See HUGINN.patch and
pkg/interfaces/huginn_tcp_start_test.go. The root rnsnet subprocess test also
runs real 128 KiB forward/reverse RPC under the race detector.

This snapshot is used via a local go.mod replace so each fork builds without
another sibling checkout or modifying a shared Go module cache.
