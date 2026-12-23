# Publishing benchmark

Use JDK 25 and the disposable disk-backed PostgreSQL service. Check that
project `jpgmq-test` and loopback ports 55432 and 55433 are unused first.
The benchmark uses the test administrator only to create and drop an isolated
database and role. All publication uses an ordinary database owner. Never
point it at a shared server or application data.

```sh
(
  set -eu
  trap 'just postgres-down' EXIT
  just postgres-up
  ./gradlew --offline benchmark --args=quick
  ./gradlew --offline benchmark --args='quick delay'
)
```

`sample` replaces `quick` with longer fixed-count runs. Run one at a time.
A full sample has 192,000 measured messages plus warmups. To run a subset,
list cases after the profile and optional `delay`. For example, this direct
comparison measures 141,800 messages plus warmups.

```sh
./gradlew --offline benchmark --args='sample one-json eight-json 32-json 500-json send-default send-alternating'
```

Each case aborts if
the measured WAL exceeds 128 MiB. Set an external time limit. Neither that
post-run guard nor the WAL count bounds physical disk usage.

Each RESULT line gives case, calls, messages, WAL bytes, elapsed nanoseconds,
p50 and p99 call nanoseconds, socket turns, delayed exchanges (−1 if direct),
total stored offsets including warmup and measured publication statements.
The statement counter counts successful JDBC executions separately from
socket turns, which include pool traffic. The proxy pauses 1 ms per response
burst. Compare its exchange count with the client socket meter. WAL includes
any concurrent cluster activity. Latencies use nearest ranks. Throughput
includes drain. For send, the producer observes receipts in order with up to
4,000 outstanding. The measured interval starts before each admission and
ends when the receipt is checked. This includes queueing and observation lag.

The eight-connection Hikari pool is prefilled. Each case warms up before
measurement. Values are 256 bytes of repetitive JSON or seeded random data.
Keys are 12 bytes. Calls use one partition except for the 500-record case
which explicitly cycles through eight. The `send-json` case uses a
1 MiB target and 5 ms linger. Both `send-default` (one topic) and
`send-alternating` (two topics in turn) use the default publisher. The
16 KiB target or 500 records wakes the sender. A backlog can grow to
2,000 records or 16 MiB of charged bytes per statement. These finite
workloads do not establish steady-state capacity, cleanup cost or a
production latency bound.
