# Storage

Flyway installs the topic catalog and partition heads in the `jpgmq` schema. Initialization refuses pre-18 servers and validates migration checksums.

Each topic owns a logged parent named by its numeric id and four list
partitions allocated at creation. A head holds the next offset and segment
for one partition. The slot is the segment modulo the ring size. There is no
rotation yet. Index entries include optional 32-bit prints. The maximum number
of records is 500, reduced on small pages to leave room for B-tree overhead.

Publishing groups records by partition, splitting at the page-dependent
record cap and 1 MiB of message bytes. The client supplies the number of
preceding records per chunk. PostgreSQL locks the distinct heads in partition
order and updates each once. UPDATE RETURNING supplies the post-wait base
and slot. Reservation and insert share a statement and roll back together.
The final left join always evaluates the count check, even with no matching
heads. Direct DML, rules, row filters and triggers on library tables are
unsupported. Counting detects suppression but cannot detect substitution.
