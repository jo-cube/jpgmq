# Publishing

Call `Jpgmq.initialize(dataSource)` to install the schema. The application owns the data source. Publishing is unavailable at this revision.

Use `Jpgmq.createTopic(connection, TopicConfig("events", 4))` with auto-commit
disabled. Commit to keep the topic or roll back to discard its tables.
Reopening requires an identical definition. Retention defaults to seven days.
This setting is recorded only. No cleanup runs. The server must support the
default LZ4 compression or the application must choose `Compression.OFF`.
