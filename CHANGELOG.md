# Changelog

Notes are grouped by the version printed by `lwwo --version`. The
[release list](https://github.com/xandral/lwwo/releases) shows which versions
have published binaries.

## 0.1.0

First experimental distribution of lwwo for Linux and macOS.

- One executable runs workflows locally, schedules them on a master and
  executes tasks on workers. A terminal UI shows runs and logs.
- `lwwo init` creates a two-task workflow in an empty directory.
  `lwwo check` validates it offline and `lwwo local` runs it once.
- The installer selects a package by operating system and CPU, verifies
  its SHA-256 digest and checks the executable version before installation.
- Each archive includes the documentation, a retry example and a CSV report.

**Compatibility.** This build uses SQLite schema 3. It includes automatic
migrations from schemas 1 and 2. Master, workers and clients should use the
same lwwo version.

**Operating limits.** Only trusted workflows belong on a worker. API tokens
grant administrative access. Scheduling pauses when the single master is
down, and tasks can run more than once after a network partition.
