<p align="center">
  <img src="docs/images/lwwo.png" width="104" height="104" alt="lwwo owl">
</p>
<h1 align="center">lwwo</h1>
<p align="center"><strong>DAGs without the drag.</strong><br>
A lightweight workflow orchestrator with scheduling, retries and live logs in one binary.</p>
<p align="center">
  <a href="#install">Install</a> ·
  <a href="#quick-start">Quick start</a> ·
  <a href="#a-report-from-real-files">Example pipeline</a> ·
  <a href="docs/operations.md">Operations</a> ·
  <a href="docs/configuration.md">Configuration</a> ·
  <a href="docs/design.md">Design</a>
</p>

![The terminal graph for a sales run. The selected enrich task feeds two parallel models, followed by report and publish.](docs/images/tui.png)

If `model-a` fails in the graph above and `model-b` succeeds,
**`lwwo rerun <run>` retries just the failed branch**. Once `model-a`
succeeds, `report` and `publish` can run. The other five tasks stay
finished. The run retains its parameters, workflow version and logs from
every attempt.

One Rust binary runs the scheduler, workers, CLI and terminal UI. SQLite
holds the run history. The same YAML works for a single local run, a
recurring job on a personal machine or a pool of workers connected over
mutual TLS.

**Experimental** · Linux and macOS · [MIT](LICENSE) · [Test coverage and known limits](docs/status.md)

## Install

The installer selects the [latest release](https://github.com/xandral/lwwo/releases/latest)
for Linux or macOS on x86-64 or ARM64, verifies the archive's SHA-256
checksum and puts the executable in `$HOME/.local/bin`.

```sh
curl -fsSL --proto '=https' --proto-redir '=https' \
  https://github.com/xandral/lwwo/releases/latest/download/install.sh -o install-lwwo.sh &&
  sh install-lwwo.sh
export PATH="$HOME/.local/bin:$PATH"
lwwo --version
```

**Offline.** In a directory with `install.sh`, one [matching archive](docs/installation.md#install-offline)
and its `.sha256` file, `sh install.sh --archive ./lwwo-*.tar.gz` installs
the executable. An extracted archive also works directly with
`export PATH="$PWD/bin:$PATH"` and includes the examples below.

**From source.** The [source build](docs/installation.md#build-from-source) needs Rust, a C
toolchain and `protoc`. In a checkout, `cargo build --release --locked`
produces `target/release/lwwo`.

[Pin a version or install offline](docs/installation.md) ·
[Upgrade and rollback](docs/installation.md#upgrade-and-rollback) ·
[Changelog](CHANGELOG.md)

## Quick start

The binary includes a workflow that runs two commands in sequence.
These commands work in an empty directory.

```sh
lwwo init
lwwo check hello.yaml
lwwo local hello.yaml --param name=Ada
```

`init` writes [hello.yaml](examples/dags/hello.yaml) and preserves any existing
file. `check` prints dependencies offline. `local` starts a temporary master
and worker, prints `Hello, Ada!` and ends with `hello: success`. Editing the
commands in `hello.yaml` and running `local` again needs no server setup.

**Only trusted files should run.** Tasks execute as the current user.
`local` removes its temporary state on completion. Files that tasks write
outside their working directories persist.

For a tour with simulated data, `lwwo tui --demo` opens the run list.
<kbd>↓</kbd> <kbd>Enter</kbd> <kbd>Tab</kbd> opens the graph pictured above.
<kbd>Enter</kbd> shows the selected task's logs, <kbd>?</kbd> lists the keys
and <kbd>q</kbd> quits.

## See a retry

The remaining examples use the `examples/` directory from the
[unpacked archive](docs/installation.md#install-offline) or source checkout.

```sh
lwwo check examples/dags/etl_sales.yaml --next 3
lwwo local examples/dags/etl_sales.yaml --param country=FR
```

`check` previews the next three scheduled times in Europe/Rome. The first
`clean` attempt deliberately fails. After a five-second delay it retries,
then `load` runs. The last line is `etl_sales: success`.

## A report from real files

The [report workflow](examples/dags/sales_report.yaml) validates a
[two-column sales file](examples/sales.csv), computes per-country and grand
totals in parallel, then publishes a CSV. It uses standard Unix tools.

```sh
reports="$(mktemp -d)"
lwwo local examples/dags/sales_report.yaml \
  --param input="$PWD/examples/sales.csv" --param output="$reports"
```

The last task prints the report and its path, `<output>/<run-id>/report.csv`.

```csv
country,amount_cents
DE,1100
FR,1050
IT,1850
TOTAL,4000
```

Each attempt starts in a fresh working directory. Tasks share files through
a path derived from `{{ run.id }}`. On multiple machines that path must
be accessible to all eligible workers. The master stores logs and exit
codes. The data stays on the storage chosen by the workflow.

## A workflow in YAML

A DAG is a directed acyclic graph of commands. Each `run` is an executable
and its arguments. `needs` lists the tasks that must succeed first.

```yaml
name: nightly
schedule: "0 3 * * *"
timezone: Europe/Rome
params:
  country: IT

tasks:
  extract:
    run: [echo, "Extracting {{ params.country }} for {{ run.date }}"]
    retries: 2
    retry_delay: 30s
  publish:
    needs: [extract]
    run: [echo, "Publishing run {{ run.id }}"]
    timeout: 1m
```

Commands can call an installed program, an absolute script path or an explicit
shell. A shell script can use quoted variables such as `"$LWWO_PARAM_COUNTRY"`.
The [YAML reference](docs/configuration.md#dag-file) covers templates, labels,
timeouts, overlap policies and daylight-saving transitions.

## Keep a schedule and inspect runs

On a personal machine, `lwwo standalone` starts the master and one worker,
stores data in `./lwwo-data` and listens on `127.0.0.1:7070`. All local
users can submit commands. Shared hosts need [authenticated workers](docs/operations.md#multiple-machines).

```sh
lwwo standalone
```

In a second terminal with the same `PATH` and working directory,
`lwwo status` shows the master's address. The default is `127.0.0.1:7070`.

```sh
lwwo status
lwwo apply examples/dags/etl_sales.yaml
lwwo run etl_sales --param country=FR
lwwo tui
```

The first `apply` stores a version and activates the schedule. The sample
runs at 03:00 in Europe/Rome. `lwwo pause etl_sales` suspends future
scheduled runs. Applying another version preserves the pause.

| Goal | Command |
| --- | --- |
| Find a run ID | `lwwo runs --dag etl_sales` |
| Inspect tasks and placement problems | `lwwo show <run>` |
| Read the first attempt | `lwwo logs <run> clean --attempt 1` |
| Retry failed tasks and their skipped dependants | `lwwo rerun <run> --wait` |
| Repeat one branch | `lwwo rerun <run> --task clean` |
| Process a past date | `lwwo run etl_sales --at 2026-10-01T03:00` |

## Use in scripts

```sh
lwwo check examples/dags/*.yaml
lwwo run etl_sales --wait --timeout 5m
```

`run` normally returns as soon as the master accepts the run. With `--wait`
the initial ID and state go to stderr, the final ID and state go to stdout,
and only a successful run exits with code 0. A client timeout stops the wait.
The run continues and `lwwo wait <run>` can follow it again. The same flags
work with `rerun`.

## How it works

The master commits assignments to SQLite before pushing work over a worker's
outbound gRPC stream. A small guardian process supervises each task. A
restarted worker can pick up running tasks from its journal. The terminal UI
talks to the HTTP API and works over SSH.

There is one master. Scheduling pauses during downtime. Delivery is **at
least once**, so a network partition can lead to duplicate execution. Tasks
should tolerate retries. API tokens grant administrative access and tasks
share the worker's privileges. The project has yet to see production use.

[Operating guide](docs/operations.md) · [Design and run lifecycle](docs/design.md) ·
[Design decisions](docs/decisions.md) · [Database schema](docs/database.md) ·
[Project status](docs/status.md)

## Development

`lwwo-core` implements scheduling and recovery as a deterministic state
machine with zero dependencies. `lwwo` handles processes, storage, networking
and the user interfaces. The end-to-end suite starts real processes on
temporary loopback ports and includes a test that waits for a cron tick.

```sh
cargo test --locked --workspace
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo fmt --all --check
```

`make dist` writes the native archive, checksum and installer to `target/dist/`.
These three files can be shared with a colleague on the same platform.
`make test-dist` also installs the archive in a temporary home and runs
all three examples. [Release checks and publishing](docs/releases.md)
