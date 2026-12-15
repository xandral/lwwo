# Project status

lwwo is experimental. It runs workflows end to end on Linux and macOS.
Production use and an independent security review are still outstanding.
The [operating guide](operations.md) describes the trust model and recovery
procedures. The [design](design.md) describes the implementation.

## What works today

| Area | Capabilities |
| --- | --- |
| Installation | Native archives, SHA-256 verification, version selection and [offline installation](installation.md#install-offline) |
| Local development | A built-in starter workflow, offline validation, cron preview, foreground execution of one YAML file, terminal demo |
| Scheduling | Dependencies, time zones, catch-up, overlap policies, retries, selective reruns |
| Master | Event loop, SQLite persistence, HTTP API, gRPC dispatch, log storage, online backup |
| Worker | Per-attempt journal, process supervision, timeouts, Linux cgroups and log shipping |
| Operations | CLI and TUI, live logs, scriptable waits, worker drain, failure and placement webhooks |
| Authentication | Internal certificate authority, API and join tokens, mutual TLS for workers, certificate renewal and revocation |

## Verification

- **Core tests and simulations** exercise scheduling, retries and recovery with a deterministic clock. A simulation runs a week of hourly jobs on unreliable workers and can replay the same seed.
- **CLI and terminal tests** check offline validation, schedule previews across daylight-saving changes, screen rendering and key sequences.
- **Distribution checks** exercise platform selection, checksum rejection and safe replacement. `make test-dist` also installs the native archive and runs the three examples in a temporary directory. [Release procedure](releases.md)
- **Process tests** use temporary directories and loopback ports. They exercise the CSV example, retries, placement, failed and cancelled jobs, waiting on queued reruns, timeouts, master and worker restarts, bounded logs, alerts, authentication, backup and recovery.
- **Additional Linux checks** cover timerfd and cgroups. Previous tests on a Docker network exercised a master, two workers and a client on separate containers, including a network partition, a master restart and a live terminal session.

The [development commands](../README.md#development) run the workspace tests,
lint checks and formatting checks. The process tests require permission to
bind loopback sockets.

## Measurements

Earlier measurements from a release build on one laptop. Workload, hardware and storage affect these figures.

| Measure | Value |
| --- | --- |
| Size of the binary | 17 MB |
| Master and worker at rest | 10 MB of memory, 0% CPU |
| 1,000 independent empty tasks on 16 slots | 8.9 s, about 110 tasks per second |
| A chain of 300 empty tasks | 3.7 s, about 12 ms per task |
| Memory after those 1,300 tasks | 18 MB |

## Known limitations

Points where the implementation does less than [design.md](design.md) states.

- [ ] **Skipped occurrences:** with `overlap: skip` the skipped occurrence appears only in the master's log. The schema has no place to record it; a column or an additional state is needed.
- [ ] **Master epoch:** a number that increases at every start and is sent to the workers would let them refuse the orders of a stale master. It is postponed together with high availability, since after a restore from backup the number would go backwards.
- [ ] **Token roles:** every API token currently grants full access. A read-only token belongs to the postponed topic of users and permissions.
- [ ] **systemd executor:** on Linux with systemd the guardian of a task could be process 1, which never dies (`systemd-run`); at present the shim is always used.
- [ ] **Custom API certificate:** the master serves it, but CLI and TUI can verify only the internal CA.
- [ ] **Retries after a restart:** a task requeued after a master restart may have fewer retries left than it should, because the database does not record when it was requeued.
- [ ] **Peak memory** is available only with cgroups, hence only on Linux and with permission to create them.
- [ ] **Scheduling test:** it failed once and the failure was not reproduced. The likely cause is the port collision between parallel tests that was fixed later; this is not proven.
- [ ] **Interrupted renewal:** if the worker stops between the master's response to `Renew` and saving the new certificate, its old certificate is no longer valid and it must join again after `lwwo worker remove`. The master could accept the previous certificate until the new one is first used.
- [ ] **A worker cut off from the network keeps its tasks** (see "Surviving a worker restart"). Stopping them after `heartbeat_timeout` without contact with the master would also stop every task whenever the master is down for longer than that.

- [ ] **Live log over half the limit:** while an attempt runs, `follow` shows its output only up to half of `max_per_attempt`; the kept end appears when the log is closed. Reading the `.tail` files while the attempt runs would remove the gap.

## Release priorities

1. **Distribution.** Verify installation from each published release and add publisher signatures for the packages.
2. **Recovery.** Preserve retry budgets across restarts, cover interrupted credential renewal and exercise a full restore from backup.
3. **Operational visibility.** Record skipped schedule occurrences, expose metrics and improve live access to large logs.

## Roadmap

- [ ] Map and loop for agentic workflows. The implementation comes later, but the engine must account from the start for a graph that grows during the run.
- [ ] Required parameters, without a default.
- [ ] A compiled graph stored in the database, or a cache of the graphs of frequently scheduled DAGs: only if building from the YAML becomes a visible cost.
- [ ] Triggers between DAGs: B starts when A ends.
- [ ] Users and permissions for CLI and TUI.
- [ ] Logs on S3 instead of the master's disk.
- [ ] Memory-based scheduling, with evictions and task classes.
- [ ] Lineage between DAGs and data, with SQLite's recursive queries or GraphQLite on the same file.
- [ ] Fail-fast runs: stopping a run at its first failure, as a per-DAG option.
- [ ] Replaying a run step by step from the stored events of the core.
- [ ] Simulating future runs with the core, a simulated clock and historical durations.
- [ ] Reusable tasks, defined once and referenced from several DAGs.
- [ ] A Docker image.
