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
Each sample has 112,000 measured messages plus warmups. Each case aborts if
the measured WAL exceeds 128 MiB. Set an external time limit. Neither that
post-run guard nor the WAL count bounds physical disk usage.

Each RESULT line gives case, calls, messages, WAL bytes, elapsed nanoseconds,
p50 and p99 call nanoseconds, socket turns, delayed exchanges (−1 if direct)
and total stored offsets including warmup. The proxy pauses 1 ms per response
burst. Compare its exchange count with the client socket meter. WAL includes
any concurrent cluster activity. Latencies use nearest ranks. Throughput
includes drain. For send, the producer observes receipts in order with up to
4,000 outstanding. The measured interval starts before each admission and
ends when the receipt is checked. This includes queueing and observation lag.

The eight-connection Hikari pool is prefilled. Each case warms up before
measurement. Values are 256 bytes of repetitive JSON or seeded random data.
Keys are 12 bytes. Calls use one partition except for the 500-record case
which explicitly cycles through eight. Saturated sends use 5 ms linger,
a 1 MiB target and a 500-record cap. The default 16 KiB target would produce
different batches. These finite workloads do not establish steady-state
capacity, cleanup cost or a production latency bound.
