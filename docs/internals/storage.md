# Storage

Flyway installs the topic catalog and partition heads in the `jpgmq` schema. Initialization refuses pre-18 servers and validates migration checksums.

Each topic owns a logged parent named by its numeric id and four list
partitions allocated at creation. A head holds the next offset and segment
for one partition. The slot is the segment modulo the ring size. There is no
rotation yet. Index entries include optional 32-bit prints. The maximum number
of records is 500, reduced on small pages to leave room for B-tree overhead.
