# Pre-release cleanup assessment

This is an inventory for a separate consolidation milestone. No migrations or
historical tests have been removed. There is no published-schema compatibility
obligation yet; the existing no-mixed-version deployment rule remains unchanged.

## Initial schema

Replace V1–V12 with one initial migration representing the **final** schema,
constraints, indexes, triggers, and functions. In particular:

- Use the final `storage_windows` states/timestamps, per-partition sealing ends,
  replay/deletion boundaries, durable group/bootstrap fields, and maintenance claims.
- Keep V11's final `create_compacted_storage` definition, including the tombstone-age
  partial index. Do not create an earlier base and then replace its definition.
- Remove backfill-only `INSERT ... SELECT`, `DO` loops over existing topics,
  deadline grants for V9 bootstraps, and historical index/constraint replacement.
- Preserve the topic-creation and partition-initialization triggers that create
  final storage/frontiers/floors/maintenance metadata for **new** topics. These are
  current invariants, not obsolete upgrade machinery.
- Preserve timeout bounding, exact binary key identity, and all current FK/check
  constraints. Do not merge the distinct locking protocols while rewriting DDL.

Before removing the old chain, compare an ordinary-role database initialized from
V1–V12 with one initialized from the proposed baseline: catalog constraints/indexes,
function and trigger definitions, initial/new-topic behavior, then the complete
behavioral suite. This is a one-time consolidation check, not a new migration
framework. Existing development databases will need explicit recreation; do not
baseline, repair, or silently accept their old history.

## Historical tests

Retire migration-target/upgrade cases in `JpgmqIntegrationTest` (V1/V2),
`ConsumerGroupsIntegrationTest` (V4), `GroupProgressIntegrationTest` (V5),
`StorageWindowsIntegrationTest` (V5), `RetentionIntegrationTest` (V6),
`CompactionIntegrationTest` (V8), `BootstrapIntegrationTest` (V9),
`BootstrapLifetimeIntegrationTest` (V10), `TombstoneExpirationIntegrationTest` (V11),
and `MaintenanceIntegrationTest` (V12). `MigrationV11IntegrationTest` exists entirely
to test a development upgrade and can go with it.

Keep and update fresh/repeated/concurrent initialization, ordinary-role operation,
transaction rollback, DDL interruption, ownership/floor/compaction visibility, and
integrity tests in those same classes. Replace history-version assertions with the
new baseline version. Do not delete entire behavioral classes because they also
contain an upgrade case.

`CompactionDesignExperimentTest` and `compaction-design-{costs,plans}` describe
alternatives now covered by production tests. Remove them from routine `build`
validation after confirming the production suite retains atomic-publication,
wide-key/collision, and replay guarantees. Its deliberately disabled autovacuum and
fillfactor experiments are not production requirements.

## Documentation and benchmark surface

The README is 685 lines before this milestone, with detailed SQL/protocol sections
duplicated in focused documents. Keep quick lifecycle/publish/consume/bootstrap/
recovery examples there and link to one authoritative contract per feature.
Remove milestone numbers and the old public-reservation API narrative while keeping
the real sparse-offset and rollback invariants.

`docs/compacted-storage.md` is a 370-line design/alternatives report overlapping
`docs/compaction.md` and bootstrap/deletion-history documents. Reduce it to a short
architecture decision/proof, or fold the still-relevant parts into the implemented
contract. Check future-tense reclamation/expiration language against current code.
Keep experimental cost reports distinct from supported behavior.

Review the numerous raw plan/CSV snapshots under `benchmarks/`: retain a small set
of reproducible, versioned baselines with their workload/durability caveats. Prune
superseded design plans and duplicate intermediate outputs; Git retains historical
results. Do not rerun every old benchmark merely to refresh prose. Decide which
specialized JavaExec tasks are useful before reducing repeated Gradle declarations;
do not replace them with a general benchmark framework.

Benchmark database/connection-lifecycle helpers are duplicated. A small shared
development fixture could replace those copies when the retained harnesses are
known. Older publishing/window/compaction benchmark helpers use `postgres` for
application work; retained harnesses should consistently use ordinary roles, as
the current integration and agent checks do. No production pool should be added.

## API and operational boundaries

No public API change was justified by the mixed run. Preserve initialization versus
maintenance startup, explicit batch commit, explicit bootstrap/resume/reset, borrowed
buffer lifetimes, caller-owned scopes/DataSources, and uncertain commit outcomes.
Separate `PublicationOutcome`/`ConsumerCommitOutcome` types describe different
operations; merging them for naming uniformity would not simplify these contracts.
Keep log SQL, ownership locks, and replay checks separate where their snapshot and
lock requirements differ. Repeated validation SQL alone is not evidence that a
generic repository abstraction would help.

Reclaimed physical windows leave `storage_windows` and `window_partition_ends`
history. The mixed run measures this accumulation explicitly. Safe pruning is a
separate protocol decision, not deletion of development artifacts: active-window
start checks use predecessor ends, and maintenance state/FKs can reference older
windows. Do not remove such rows without specifying the retained dependency set.
Ordinary vacuum and pool sizing also require longer operational validation; a
five-second fixture cannot establish their sustained bounds.
