# Pinned native Reticulum-Go snapshot

Source: https://github.com/Quad4-Software/Reticulum-Go
Canonical module: git.quad4.io/reticulum/Reticulum-Go
Commit: de8050d9c42b6b8c06095315f880981027ee8086
Version: v1.6.2-0.20261127101334-de8050d9c42b

Only pkg/, internal/, go.mod, go.sum and LICENSE are copied. CLI, examples,
Python interoperability harnesses outside these directories and nested vendor
are not needed by the embedded library.

Local changes: TCPClientInterface.Start must not start a second readLoop when
construction already connected. onConnected already owns that reader. Two
readers split HDLC frames and race on the shared buffer, intermittently
stalling multi-hop RPC/Resources. See HUGINN.patch and
pkg/interfaces/huginn_tcp_start_test.go. The root rnsnet subprocess test also
runs real 128 KiB forward/reverse RPC under the race detector.

TCP recovery also binds each reader and failure to its original socket, with a
private read buffer. Late EOF/write errors cannot close a replacement connection.
Frame writes have a 15-second deadline so a suspended/unreachable peer cannot
block link teardown or core shutdown indefinitely. The reconnect driver preserves
failures reported during its connection callback instead of losing the retry.
Regression coverage: `pkg/interfaces/huginn_tcp_recovery_test.go`.

The backbone hub blocks in epoll/kqueue until socket activity instead of waking
every millisecond. A dedicated pipe wakes the event loop on shutdown, including
shutdown before the first wait. Negative poller timeouts mean an indefinite wait;
interrupted indefinite waits are retried. Regression coverage in
`pkg/backbone/huginn_idle_test.go` checks idle blocking and shutdown races;
`TestHubEchoAllBackends` also exercises sending again after idle periods.

`HUGINN.patch` contains the production changes relative to the pinned commit;
apply it with `git apply --unidiff-zero HUGINN.patch`.

This snapshot is used via a local go.mod replace so each fork builds without
another sibling checkout or modifying a shared Go module cache.
