# Compacted storage and replay

**Milestone 11 design proposal and experiments.** The implemented bounded subset is
documented in [compaction behavior](compaction.md), including physical source
reclamation. [Explicit bounded bootstrap](bootstrap.md) adds protected logical cuts;
[tombstone expiration](tombstone-expiration.md) adds separate deletion-history validity.
This report records the original design, not current API status.

**At the time of these experiments:** Milestone 10 is committed as
`7beb77a` (`feat(consumer): add explicit offset reset`). This milestone changes no
production schema/API. SQL experiments and measurements accompany this report.

## Decision

Use a **logged, mutable keyed base plus the existing recent append log**. Prepare
an immutable delta from a bounded prefix of an eligible sealed window. Replace only
touched base keys and advance compaction frontiers in **one PostgreSQL transaction**.
Its COMMIT is the publication point. PostgreSQL MVCC preserves the old base until
that commit; preparation never writes the visible base. No whole-base copy, custom
version ranges, reader-pinned generations, or new producer query is necessary.

Key identity is **(topic, logical partition, binary key)**. Explicit publishing
partition overrides already allow the same key in different partitions. Topic-wide
key uniqueness/ordering would conflict with that API. Default Murmur3 routing gives
equal keys the same partition; callers overriding it must preserve their intended
key placement. Null keys remain rejected by Kotlin and PostgreSQL.

A latest non-null record remains indefinitely until a newer record for that key
replaces it or deletes the key. Original offsets, binary headers, timestamps and
payloads are copied unchanged. Compaction preserves keyed state, not every historical
application event or intermediate deletion side effect.

Three different positions must remain distinct:

| Position | Meaning | Changes when |
| --- | --- | --- |
| `F[p]`, compaction frontier | Exclusive prefix represented by the base | A staged delta is published |
| `D[p]`, existing replay floor | Minimum ordinary resume position after uncovered deletion history is lost | Tombstones are expired, not ordinary folding |
| `C[group,p]`, durable cursor | Exclusive next delivery position acknowledged by that group | Initialization, fenced commit, or explicit reset |

`0 <= D[p] <= F[p] <= committed partition end`. A valid `C` can be **below F**.
Physical window ends are evidence for prefix completeness, not any of these cursors.

## Alternatives and tradeoffs

| Approach | Advantages | Principal drawback |
| --- | --- | --- |
| **Selected: staged delta, MVCC apply transaction** | O(changed keys); native visibility/rollback/GC; two base indexes; simple reads | Apply transaction contains all work in that bounded prefix |
| Future-generation validity ranges | Heavy preparation can commit in chunks; tiny generation/frontier publication | Extra old-row updates, validity filters, cleanup journal and abort protocol; more WAL/dead tuples |
| Immutable full generations, bucket copies or delta runs | Old generation is easy to retain; bulk deletion instead of base vacuum | Full copies are O(base size); random small changes touch many buckets; delta runs require shadow-key filtering/merges before ordered replay |

Future ranges are sound only if payloads are immutable, newly prepared rows have
`born=G+1`, old rows get `retired=G+1`, and every reader tests
`born <= G AND (retired IS NULL OR G < retired)`. `retired IS NULL` alone is wrong
while preparation is committed but unpublished. An abandoned generation cannot
simply be skipped: all its rows/end markers must first be undone, or that same run
must be resumed. This complexity is unnecessary with measured bounded apply costs.

A separately committed in-place base overwrite followed later by a frontier update
is **unsafe**. Staging without an atomic base/frontier commit is not the selected design.

## Proposed schema and indexes

Add only for compacted topics; no migration is supplied in this milestone:

- Per-topic `jpgmq.compacted_<id>`: `partition_id`, `record_offset`, non-null `key`,
  nullable `value`, encoded `headers`, original `appended_at`, and stored generated
  `key_hash = sha256(key)`. Use the log's partition/offset checks. Primary key
  **(partition_id, record_offset)** supplies ordered replay; a nonunique B-tree on
  **(partition_id, key_hash)** supplies point replacement, always followed by exact
  `key = requested_key` comparison. Do not INCLUDE large binary payloads in indexes.
- `compaction_frontiers(topic_id, partition_id, next_offset, target_offset NULL)`:
  primary key/FK using existing topic-partition identities. Nonnegative offsets,
  `target_offset >= next_offset` when present. Current F remains unchanged during
  preparation; pending targets are durable restart boundaries, not producer heads.
- `compaction_state(topic_id PRIMARY KEY, job_id bigint, status, source_window_id)`:
  FK to the topic/window metadata, UNIQUE(topic_id, job_id) for candidate identity;
  `idle/building/ready/published`. Increment job_id under this row's lock on a new
  claim; overflow aborts. One pending job per topic. This is a separate row from `topics`: putting its gate on the publisher's
  topic row would unnecessarily contend with `Publisher`'s existing `FOR SHARE` lock.
  Job IDs fence stale preparation only; readers do not use a base generation.
- `compaction_candidates(topic_id, job_id, partition_id, record_offset, window_id)`:
  primary key on job/topic/partition/offset, linked to the current job and source
  window metadata. These are original-record references, not copied payloads.
  Physical log tables are per topic, so exact source-record existence is validated
  by the transaction rather than a cross-table foreign key.
- When tombstone expiration is implemented, add a base index on
  `(appended_at, partition_id, record_offset) WHERE value IS NULL`. No expiry index
  or bootstrap field is needed merely to fold logs while retaining latest tombstones.

Binary keys have no new artificial size limit. PostgreSQL's B-tree entry-size limit
makes a primary key directly containing arbitrary `bytea` unsuitable. The experiments
reject an incompressible 16 KiB B-tree key with SQLSTATE `54000`, then successfully
store/look it up using the digest. Digests are **not unique identities**: exact
comparison handles collisions. A forced-collision experiment verifies isolation.
`sha256(bytea)` is built in; no extension/dependency is required.
[PostgreSQL B-tree limit](https://www.postgresql.org/docs/18/btree.html),
[binary functions](https://www.postgresql.org/docs/18/functions-binarystring.html).

There is one current base record per exact key, enforced by the single database-gated
compactor and checked candidate uniqueness. A unique digest constraint would lose
this collision guarantee. Direct schema-owner SQL can violate the protocol, as with
existing offset/window invariants. Unchanged keys are never copied to a new base.

## Preparation, publication and reclamation

1. **Claim a bounded source prefix.** Lock the topic's compaction-state row, inspect
   durable F and the oldest not-yet-covered sealed window. Initially reuse retention
   eligibility: database elapsed time since sealing must satisfy the configured period.
   This conservatively protects *every* tombstone, including superseded ones, before
   its original window can disappear. Producers already drained that window at sealing.
2. Fix target offsets inside that immutable source and persist the job/ranges. Start
   with an internal bound of **1,000 source records / 8 MiB per publication**, allowing
   one oversized record for progress, following existing read-budget policy. These are
   proposed internal limits, not public configuration or a latency/WAL guarantee.
   Large existing TOAST values replaced by small records are not bounded by source bytes;
   measure that case before selecting production replacement budgets. A source
   prefix ends at its last included offset + 1, never at `start + record_count`.
   An empty remainder may reach the recorded sealed end because that source is immutable.
3. Prepare one winner per exact `(partition,key)` from those ranges, with maximum
   original offset (`DISTINCT ON` ordered by partition/digest/exact key/offset descending).
   Persist only winner references. Fetch payloads later through the log's primary key.
   Bounded source selection also bounds deduplication/sort work. Verify source cardinality,
   original payload identity on retries, and complete ranges before marking the job ready.
   Preparation changes neither base, F, D nor group progress.
4. **Apply and publish.** In one short READ COMMITTED transaction, lock the same
   compaction-state row and selected frontier rows in partition order. Verify the
   expected job ID/status/current ranges; stale workers cannot apply an old job.
   Delete base rows matching candidate partition/digest/**exact key**; insert each
   winning original record, including its nullable value, headers and timestamp.
   Update F to the fixed targets and status to published. Latest tombstones are kept.
   COMMIT all of this together. Rollback restores both the old base and old F.
5. A raw window becomes `reclaiming` only after **every F[p] covers that window's
   sealed end**, its minimum lifetime has elapsed, and all needed keyed state/deletions
   have published representation. Partial prefix jobs do not permit early window drop.
   On retry, inspect published state instead of reapplying a delta. Clean candidate
   rows/pending targets before admitting another job; retain the last job identity
   until replacement, rejecting mismatched stale requests.
6. Reuse the **physical** detach/finalize/drop protocol from retention, with a window
   metadata lock and catalog inspection. Do not call `Retention.publishFloor` for a
   compacted window: advancing D to its end would invalidate otherwise valid replay.
   DETACH CONCURRENTLY runs on auto-commit; pending detach uses FINALIZE on the guard's
   connection. Base replacement uses ordinary MVCC vacuum, not physical generation GC.

Frontiers are per partition so a large window can be consumed in bounded transactions;
physical partitions remain per window, not per logical partition or per apply job.
The lock order is compaction control -> source-window metadata -> selected frontiers
-> replay floors (only when needed), all before opening the log. Publication touches
only its source window's lifecycle row. Physical cleanup holds only its own obsolete
window row and checks monotonic F without locking the compaction controller/frontiers.
Do not lock older reclaiming rows or call detach inside the apply transaction: an
older detach may already be waiting for that transaction's log-parent read lock.
This avoids a cross-connection/cross-window lock cycle; a real retention experiment
verifies that the source transaction can finish while older cleanup drains it.

Compactors serialize only against that topic's compaction control. Publishers never
write the base or acquire this lock. Shared CPU/I/O/WAL remain real contention sources.

For `retention=null`, preserve the current **unlimited history** meaning: no raw
window becomes age-eligible and tombstones never expire. Do not silently interpret
null as zero or as a new tombstone-only policy. Compacting/reclaiming unlimited raw
history would require an explicit policy decision; this conservative choice is a
review point for existing compacted topics created with the default null setting.

### Why unpublished work cannot change replay

Let `B_F` represent the latest record of each key below F and `R_F` the original
recent records at/above F. Preparation touches only candidate metadata. During the
apply transaction, other sessions see the old committed versions of deleted base
rows, cannot see new uncommitted base rows, and still see old F. After COMMIT, they
see the complete replacement base and new F. A reader statement outside the apply
transaction cannot combine old F with new base contents. PostgreSQL retains old tuple versions for older active
snapshots; raw-window detach must also wait for old users of the log parent.
[Statement snapshots](https://www.postgresql.org/docs/18/transaction-iso.html).

Folding a prefix is replacing it with its greatest-offset record per key. Any removed
record has a later representative for that same partition/key. Thus ordinary folding
cannot permanently strand a previously materialized key with a stale value or omit
its final deletion. Original offsets are not changed or reissued. Superseded tombstones
can disappear only after their minimum lifetime, covered by a later representative.
Removing an *uncovered latest* tombstone is a different operation requiring D below.

## Ordered reads, restart and bootstrap

Read **base offsets < F plus recent offsets >= F**, with `record_offset >= cursor`,
in one SQL statement that obtains F inside that statement's snapshot. Never cache F
in the client between a metadata SELECT and a later data SELECT. The two sources
are disjoint by offset, so use `UNION ALL`, not duplicate elimination or a key join.
Do not lock F or base rows for ordinary reads; the existing floor locks protect deletion
validity. A record can move from recent to base without being delivered twice in an
uninterrupted exclusive-next cursor sequence. Gaps are normal; next is the last returned offset + 1.

Take an ordered, count-bounded prefix from **each** indexed source before the final
ordered merge/limit, using lateral ORDER BY/LIMIT if needed to preserve index scans.
Apply the existing byte-prefix sizing/oversized-first policy to bounded metadata, then
fetch only selected payloads. Candidate identities must include their source/window.
The existing reader needs this source-query extension, not a separate consumer model.
The experiment's binary-safe projection is a SQL proof, not the final payload reader.

Each poll remains snapshot-consistent; multiple polls/partitions are not a pinned,
atomically frozen historical snapshot. A representative may move forward while a
bootstrap is scanning; its newer offset is still ahead and will be replayed. Correct
ordered processing from empty state converges to the retained keyed state when caught
up. There is no fixed historical bootstrap cut or topic-wide snapshot token. Do not
advertise an empty poll from LATEST or from an arbitrary valid cursor as a full rebuild.

- New **EARLIEST** compacted groups replay from zero, including base values older
  than D, using the bootstrap qualification below once tombstone expiry exists.
- **LATEST** still initializes at the committed producer end on first successful
  initialization. It intentionally skips existing state and is not empty-state bootstrap.
- Restart/reassignment uses durable progress, bootstrap qualification and the existing
  membership/generation fence. It does not reconstruct application state by itself.
  A materialized view must be durably shared/transferred per group-partition, or the
  application must explicitly clear/rebuild it. A valid cursor proves replay permission,
  not that a replacement member possesses the preceding keyed state.
- No background process commits group progress. Existing one-outstanding-batch,
  explicit commit, ownership-loss and transaction-boundary rules continue to apply.

## Tombstone expiration and replay validity

Initially retain **latest tombstones indefinitely** in the base. This already meets
minimum lifetime and permits safe raw-window reclamation. Enable expiration only
*after* implementing the following bootstrap/commit contract, not via a wall-clock
predicate in a read query.

An expiry job selects bounded latest base tombstones whose minimum lifetime elapsed
using database time. In the same transaction that deletes them, update
`D[p] = max(old D[p], max(expired original offsets in p) + 1)`, holding the existing
replay-floor update locks in partition order. F need not change. D cannot exceed F
because these tombstones are in the folded prefix. Keeping D conservative even when
a newer recent value exists is safe. D never moves back; surviving expired rows in
older physical storage never restore permission to resume below D.

Ordinary existing consumers with `C < D` fail explicitly, including empty polling and
stale-batch commits. Previously validated read/commit transactions pin their floor
through completion; expiry waits for them. A batch with a now-invalid durable start
cannot bridge the gap by committing a later end. Consumers at/above D continue.

**Architectural conflict:** starting an empty EARLIEST rebuild at D loses live base
values with original offsets below D. Resetting to zero while retaining stale external
state also fails: a removed key may have no remaining tombstone to clear that state.
A scalar committed cursor alone cannot distinguish rebuild from resume.

The minimal extension is one nullable durable `bootstrap_floor` on each group assignment:

- New compacted EARLIEST initialization, or an explicit EARLIEST rebuild reset, stores
  `C=0` and the currently locked D as `bootstrap_floor` when D>0. Such reset requires
  empty external state for the affected partition; the library cannot verify/clear it.
  Non-compacted EARLIEST still starts at D. LATEST stores the committed end and no tag.
- A grouped read/commit is valid iff **C >= current D**, or it has a non-null bootstrap
  tag **equal to current D**. Use the existing ownership/progress/floor lock ordering.
  The tag is persisted/reloaded on assignment changes; it is not a public arbitrary seek.
- If D advances while a tagged consumer is still below it, reject rather than silently
  continuing. On a successful explicit batch commit reaching D, clear the tag atomically
  with progress. Validate the durable *starting* position/tag, not just the requested end.
- Empty polls change no durable cursor/tag. A caught-up empty/base-only partition can
  remain tagged below D indefinitely until a delivered record advances it. This needs
  no completion callback, automatic acknowledgment or long-running snapshot.

The floor tag suffices without a separate epoch: deletions below the captured D were
already covered/absent when the rebuild began from empty state. Any newly published,
uncovered deletion that this rebuild might have applied must have an offset at least
that captured D; expiring it increases D and is detected. The invariant D<=F and the
single-transaction union read are essential to this argument.

Recovery after losing deletion history is **stop, clear/rebuild affected external state,
explicit EARLIEST reset, new consumer**. A LATEST reset is an explicitly lossy choice,
not state repair. The compacted EARLIEST specialization must accompany expiry before
it is enabled; current compacted D is zero, so existing observable starting positions
need not change prematurely. No exactly-once/external-side-effect guarantee follows.

## Failure and recovery

| Failure | Required recovery |
| --- | --- |
| Interrupted candidate preparation | Resume/rebuild the same bounded job from its still-sealed source; visible state unchanged |
| Apply error/backend loss before COMMIT | PostgreSQL restores old base/frontiers; ready candidates remain for retry |
| Commit response lost | Inspect durable job status/frontiers; never assume rollback and blindly overwrite later state |
| Published base, raw window still attached | New query bounds exclude the old prefix; resume physical cleanup |
| Pending detach / detached table / interrupted drop | Existing catalog-aware FINALIZE/drop retry; never revert F or D |
| Candidate cleanup interrupted | Repeat cleanup; old job IDs cannot publish against a replacement job |
| Expiry interrupted | Base tombstone deletion and D either both commit or both roll back |
| Reader/group falls behind D | Explicit failure and application-controlled rebuild; never silently reset progress |

Do not hold a connection/lock while application code runs. Base old versions and dead
indexes require normal PostgreSQL vacuum; long transactions delay reclamation.
[MVCC/HOT costs](https://www.postgresql.org/docs/18/storage-hot.html).

## Experimental evidence and limits

`CompactionDesignExperimentTest` creates an isolated `experiment` schema in disposable
TestDatabase databases. It is **not** a production compactor, source deduplicator, job
readiness/fencing implementation, or tombstone-expiry implementation. Eleven focused tests
exercise atomic apply/rollback, future-range visibility as an alternative, concurrent
control-lock waiting with reads/appends proceeding, cross-window detach lock ordering,
old snapshot retention, interrupted
staging/publication, same-offset recovery, ordered sparse replay, premature-GC counterexamples,
bootstrap invalidation, exact binary-key lookup and forced digest collisions. Actual
window/retention/group guarantees remain covered by the existing integration suites.

Measured on PostgreSQL 18.6 Alpine 3.24, JDK 25.0.4, Kotlin 2.4.21, Gradle 9.7.1,
pgJDBC 42.7.14; Apple M4/macOS ARM64, 24 GiB host RAM; Docker Desktop 4.86.0,
engine 29.7.2, Compose 5.3.1. Disk-backed disposable volume, fsync/synchronous_commit/
full_page_writes enabled. One writer, one observer, four logical partitions, 100,000
base keys; 8-byte keys, 256-byte deterministic binary values, 5-byte empty headers.
Both layouts use the same two indexes, fillfactor 80 and experimental-only disabled
autovacuum so explicit vacuum can be observed. The merge comparison retains unused
version columns for layout comparability; production does not need them.

Small/medium changes are spread deterministically through the keyspace. The 50,000
case contains 25,000 existing-key updates, 12,500 tombstones and 12,500 new keys.
Source deltas are already deduplicated: source scanning, winner selection, candidate
preparation and full-copy empty-table creation are **excluded**. Timings include
EXPLAIN ANALYZE overhead and COMMIT, exclude connection setup, and are medians of
three trials. WAL is cluster LSN movement, including possible background/FPI work.

| Changes | Selected merge ms / WAL MiB | Future ranges stage+publish+GC ms / WAL MiB | Full-copy build ms / WAL MiB |
| ---: | ---: | ---: | ---: |
| 100 (0.1%) | 2.354 / 0.061 | 7.765 / 0.083 | 347.325 / 59.028 |
| 1,000 (1%) | 8.138 / 0.633 | 18.848 / 0.867 | 353.301 / 58.999 |
| 50,000 mixed changes | 221.852 / 27.541 | 467.042 / 46.196 | 395.964 / 63.190 |

Future-range metadata publication alone was about 1.1 ms, but required additional
pre/post-publication work. Its retirement updates were 100% HOT for small changes and
about 63% under high churn. Native VACUUM/ANALYZE additionally took median 54–85 ms
across these cases/layouts; it is excluded from the table above. These are one-shot
controlled diagnostics, not a steady-state vacuum schedule or capacity estimate.
Dead-tuple statistics are estimates (including asynchronous/HOT-pruning effects).
Under high churn, base+index relation sizes were about 85.5 MiB for ranges versus
78.8 MiB for merge before vacuum, from an approximately 56.5 MiB starting layout;
full copying also temporarily retains the old approximately 56.5 MiB generation.
These relation sizes exclude staging tables and the recent log.

[Raw costs](../benchmarks/compaction-design-costs.csv) and
[EXPLAIN/BUFFERS/WAL plans](../benchmarks/compaction-design-plans.txt) are preserved.
Small point changes use digest/offset indexes. Bounded source arms use ordered primary-key
scans before a small final sort. Broad high-churn joins can reasonably choose sequential
scans. Unpublished/obsolete range versions add scan filtering, whereas the selected
merge delegates obsolete tuple visibility to MVCC. No normal producer/read throughput
benchmark or long-duration bloat test was run; production code is unchanged.

Reproduce with the reserved Compose project stopped before switching storage modes:

```sh
docker compose -f compose.yaml -f compose.benchmark.yaml up -d --wait --wait-timeout 90 postgres
./gradlew integrationTest --tests jpgmq.CompactionDesignExperimentTest --warning-mode fail
docker compose -f compose.yaml -f compose.benchmark.yaml down --volumes
```

The fixture creates/drops its own databases/roles. Outputs are in
`build/experiments/compaction`. Do not disable autovacuum in a production implementation.

## Focused implementation sequence

1. **Milestone 12:** base/frontier/job schema, bounded staged apply, combined bounded
   reader and crash-safe raw-window cleanup. Retain latest tombstones; keep compacted
   D=0. Test real publisher/consumer integration and all candidate/job/physical recovery
   boundaries, including original metadata and repeated-key source selection.
2. **Milestone 13:** durable bootstrap-floor qualification, grouped read/commit/reset
   specialization, explicit empty-state recovery tests, then bounded tombstone expiry
   with atomic D publication. Never enable expiry before that contract is implemented.
3. Measure sustained churn/vacuum, very large keys/values and window sizing. Add scheduling
   only in a separate scoped milestone. Revisit validity ranges/immutable runs only if
   bounded atomic apply has demonstrated unacceptable operational cost.

Review before implementation: partition-scoped key identity, conservative null/unlimited
history behavior, and the requirement to clear/rebuild materialized state after a
compacted deletion gap. Gap diagnostics must explicitly request a partition rebuild
rather than imply that a cursor reset repairs application state. No schema can infer
that external state from a valid cursor.
