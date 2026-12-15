# Operating lwwo

A persistent installation keeps run history in SQLite and logs on the master's
disk. The master schedules tasks and pushes them to connected workers. Each
worker starts commands as its own operating system user. The CLI and terminal
interface both use the master's HTTP API.

The [installation guide](installation.md) covers the binary packages,
pinning a version and [upgrading a service](installation.md#upgrade-and-rollback).

## Single machine

On a personal development machine, `lwwo standalone` starts both services.
The API listens on `127.0.0.1:7070` and accepts requests from local processes
without authentication. Any user on that machine can submit commands. Shared
hosts need the authenticated setup below.

```sh
lwwo standalone --storage-data-dir=./lwwo-data --worker-slots=4
```

In a second terminal, from the repository root, the default client connects
to that address. An existing `LWWO_API`, `LWWO_TOKEN` or client configuration
can direct it elsewhere. `lwwo status` prints the target address.

```sh
lwwo status
lwwo apply examples/dags/etl_sales.yaml
lwwo run etl_sales --wait --timeout 1m
lwwo runs --dag etl_sales
lwwo tui
```

The schedule stays active while the master runs. `lwwo pause etl_sales`
suspends it. `lwwo resume etl_sales` schedules the next occurrence after
the current time. Manual runs work while a schedule is paused.

## Multiple machines

### Master

The [master configuration](../examples/master.toml) binds the API and worker
ports on all interfaces. It assumes the service account can write to
`/var/lib/lwwo`. The master creates its own certificate authority, a worker
join token and an administrator token on first start.

```sh
lwwo master --config examples/master.toml
```

In a second shell on the master, under the same service account, these
commands select the local API and print a join token for the worker.

```sh
export LWWO_API=127.0.0.1:7070
export LWWO_TOKEN="$(cat /var/lib/lwwo/admin.token)"
lwwo status
lwwo token worker
```

The API token grants administrative access, including the ability to submit
commands to every worker. It belongs only on trusted client machines. A
remote client uses the master's reachable address in `LWWO_API`.

### Workers

The [worker configuration](../examples/worker.toml) assumes that
`master.internal` resolves to the master, that the service account can
write to `/var/lib/lwwo-worker`, and that the administrator has transferred
the join token to `/etc/lwwo/join.token` with mode `0600` and the worker
as owner.

```sh
lwwo worker --config examples/worker.toml
```

The join token includes the fingerprint of the master's CA. The worker
checks it before sending the secret, obtains a certificate and uses mutual
TLS on later connections. Certificate renewal is automatic. Rotating the
join token with `lwwo token worker --rotate` affects future joins.

A worker opens outbound connections to port 7071. Each task reserves one
slot by default. A task with labels needs a worker with all of them.
`lwwo workers` lists connected workers, their capacity and their labels.

### Restart or retire a worker

A separate guardian process supervises each running command. When a worker
restarts on the same data directory, it reads its journal and picks up
ongoing attempts. If the worker stays down beyond the heartbeat timeout
(30 seconds by default), the guardians stop their tasks and the master can
reassign them. A network partition can leave the original tasks running
alongside replacements. Commands should tolerate repeated execution.

Under systemd a worker service needs the following settings for tasks to
survive a worker restart. The paths assume an installed binary and local
configuration.

```ini
[Service]
ExecStart=/usr/local/bin/lwwo worker --config /etc/lwwo/worker.toml
Restart=always
KillMode=process
```

For planned retirement, `lwwo drain <name>` stops new assignments. Once
`lwwo workers` shows zero occupied slots, the worker service can stop.
`lwwo worker remove <name>` revokes the certificate and releases the name.

## Diagnosing a run

A unique prefix of the run ID works in place of `<run>`. These commands
refer to the retry in the [sales example](../examples/dags/etl_sales.yaml).

```text
lwwo show <run>
lwwo logs <run> clean --attempt 1
lwwo logs <run> clean --follow
lwwo wait <run> --timeout 5m
```

| Symptom | First check |
| --- | --- |
| A task stays ready | `lwwo show <run>` reports missing labels, unavailable slots or disconnected workers. Compare with `lwwo workers`. |
| A run stays queued | `lwwo runs --dag <name>` shows the earlier runs taking precedence under the overlap rule. |
| A command cannot find its input | Every attempt starts in a new directory. Paths to scripts and shared inputs must resolve on the assigned worker. |
| A client loses its connection | `lwwo status` checks the address and credentials. `lwwo wait <run>` resumes observation using the original run ID. |
| A run fails after retries | `lwwo logs <run> <task>` shows the latest attempt. After the cause is fixed, `lwwo rerun <run> --wait` retries failed tasks and their skipped dependants. |

A rerun adds attempts to the same run and uses the original DAG version and
parameters by default. `--task clean` reruns that task and its dependants.
`--only` narrows this to the selected task. `--all` repeats every task.
`--current` selects the currently applied definition when compatible.
`lwwo cancel <run>` cancels a queued or running job.

## Alerts

The master can send a JSON POST to a webhook. The payload includes a
readable `text` field and structured details. Delivery is best effort.

```toml
[alerts]
webhook = "https://hooks.slack.com/services/..."
waiting_after = "15m"
on_failure = true
```

`on_failure` reports a failed run and its failed tasks. `waiting_after`
reports a ready task that has waited too long for a worker, with the
reason. Each wait produces at most one alert.
[Alert delivery and payloads](design.md#alerts)

## Credentials and backups

```sh
lwwo token api --label ci --expires 90d
lwwo token list
lwwo backup
```

`lwwo token revoke <id>` invalidates an API token. All API tokens grant the
same administrative access. Tasks share the worker's privileges and may
read other tasks' files and worker credentials. Only trusted workflows
belong on a worker.

`lwwo backup` writes a consistent SQLite snapshot under the master's backup
directory while it runs. The logs, CA, token files and task outputs need
separate backups. A single master holds the lock on its data directory.
While it is down, scheduling pauses. A supervisor can restart it on the
same local disk. The default SQLite durability setting can lose recent
transactions on power loss.

[Configuration reference](configuration.md) · [Storage layout](database.md) ·
[Security model](design.md#security-model) · [Known limitations](status.md#known-limitations)
