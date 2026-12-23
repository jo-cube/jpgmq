# Storage

Flyway installs the topic catalog and partition heads in the `jpgmq` schema. Initialization refuses pre-18 servers and validates migration checksums.

Each topic owns a logged parent named by its numeric id and four list
partitions allocated at creation. A head holds the next offset and segment
for one partition. The slot is the segment modulo the ring size. There is no
rotation yet. The fixed fields of the log run from widest to narrowest
before the arrays to avoid padding between them. Index entries include optional 32-bit prints. The maximum number
of records is 500, reduced on small pages to leave room for B-tree overhead.

Publishing groups records by partition, splitting at the page-dependent
record cap and 1 MiB of message bytes. The client supplies the number of
preceding records per chunk. For a single partition, even across several
chunks, the UPDATE itself takes the head lock. For multiple partitions a
separate ordered locking step prevents opposite input orders from deadlocking.
Each head moves once. UPDATE RETURNING supplies the post-wait base
and slot. Reservation and insert share a statement and roll back together.
The final left join always evaluates the count check, even with no matching
heads. Direct DML, rules, row filters and triggers on library tables are
unsupported. Counting detects suppression but cannot detect substitution.

The sender seals and removes batches under the same lock as admission and
shutdown. Each batch owns a single private result, read by index. Observers
receive independent completions. A flush seals the current tail and waits for
its batch number. The sender releases space and advances the completed number
without waiting for observer code. Dispatch and deadline rejection synchronize
on the work item, so a rejected unsent batch cannot start later.

The covering index contains CRC32C of each key as a signed int4 with
unchanged bits. Null keys use zero and cannot match a byte key. The lookup
joins candidates back by partition, last offset and slot, then checks exact
key bytes to eliminate collisions. Absent headers use a SQL null for the
whole row. Otherwise the array holds one optional JSON text per record.
