# Security

[Report a vulnerability privately on GitHub](https://github.com/jo-cube/jpgmq/security/advisories/new).
Include the jpgmq and PostgreSQL versions and steps to reproduce the issue.
Keep credentials and application data out of the report.

Only the latest release receives security fixes. Do not use `0.1.0-alpha.1`.
Its migration left `search_path` open to untrusted objects. Start with an
empty `jpgmq` schema on alpha.2 or later. [There is no upgrade from alpha.1](docs/troubleshooting.md#a-new-version).
