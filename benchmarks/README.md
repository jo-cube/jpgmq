# Publishing benchmark

Use JDK 25 and the disposable disk-backed PostgreSQL service. Check that
project `jpgmq-test` and loopback ports 55432 and 55433 are unused first.
The benchmark uses the test administrator only to create and drop an isolated
database and role. All publication uses an ordinary database owner. Never
point it at a shared server or application data.

```sh
(
  set -eu
  trap 'docker compose -f compose.yaml -f compose.benchmark.yaml down --volumes' EXIT
  docker compose -f compose.yaml -f compose.benchmark.yaml up -d --wait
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
16 KiB target or 8,192 records wakes the sender. A backlog can grow to
8,192 records or 16 MiB of charged bytes per statement. These finite
workloads do not establish steady-state capacity, cleanup cost or a
production latency bound.

## Consuming benchmark

The ConsumingBenchmark entry point expects a disposable PostgreSQL 18
database owned by the dedicated role of the same name, bench_ followed
by 32 lowercase hexadecimal digits. Use the local fixture password and
set JPGMQ_TEST_PORT. Never point it at a shared database. Arguments are
quick or sample, direct or delay, repetition number (1 through 3) and the
database name. The direct first run creates backlogs reused by subsequent
runs. Start each JVM with two active processors and a 512 MiB heap.
Use a new database for each implementation and each profile.

Each PATH line contains the case, messages (consumer count for idle),
elapsed ns, WAL bytes, socket turns and delayed exchanges. The last three
groups of five are poll, commit and publish measurements, each giving
calls, p50 ns, p99 ns, JDBC statements and turns. For idle, the first
group counts consumer activity and the third counts maintenance. The
turn cases charge the maintenance statements to the first group. WAL
includes concurrent cluster activity. Measure alone on a durable fixture.

Backlogs have 8 partitions and 256-byte JSON values. Fixture setup
publishes eight rows at a time for the wider cases. It unpacks the
500-record rows into the single-record fixture in SQL and copies the
heads. This direct load is for the disposable benchmark only. After an initial
500-record poll and commit the sample drains 100,000 messages with a
commit per poll. The live test publishes 32 per call concurrently with
the reader. The effects test inserts each message separately. Idle
observations last 19, 19 and 22 seconds per population across the three
repetitions, one group per consumer. The idle counter may see a heartbeat
in flight at a boundary. Both socket and proxy totals are recorded.
The ring study sets the segment count per topic. It compares one occupied
segment, half and all, then repeats after VACUUM ANALYZE. Turn timing
covers opening, moving eight heads, closing and emptying. Aging the
test data is excluded.

## Database distance

Run the `io.github.jocube.jpgmq.DistanceBenchmark` main class on the benchmark
runtime classpath with Java 25, two active processors and a 512 MiB heap.
Reserve an isolated tmpfs fixture using compose.yaml alone and set
`JPGMQ_TEST_PORT`. Arguments are `sample`, `defaults` or `smoke`, injected delay in ms
(0, 10 or 20) and pool maximum (1, 2, 5 or 50). Include external time
and memory limits. Each invocation creates and removes a separate database
and role. Run alone. These profiles measure protocol and WAL costs, with
no claim about physical disk latency.

DIST reports operation, records (heads for rotation), elapsed ns, JDBC
executions, socket turns, delayed response bursts and cluster WAL bytes.
JDBC counts exclude driver BEGIN, commit, rollback and pool checks. The
caller case includes its rollback in socket turns. The lost case discards
a successful reply at JDBC. Rotation excludes artificial aging and reports
emptying separately. A sample drains 40,000 records of 256 repeating bytes
with 500 per commit. Send flushes every 4,000 admissions across one or
twenty topics with five workers. The packed cases allow a whole window to
gather before flush. The defaults profile tests the unmodified publisher
settings and omits the packed cases. Smoke uses 4,000 records with auto-commit off and
warms at most five connections, even for the 50-slot pool.
