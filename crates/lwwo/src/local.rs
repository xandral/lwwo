//! One foreground run of a YAML file, using the same master, worker and
//! HTTP client as a persistent installation. Nothing is scheduled.

use std::collections::HashSet;
use std::io::Write as _;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use serde_json::Value;

use crate::config::{ClientConfig, Dur, MasterConfig, WorkerConfig};
use crate::dsl::Dag;
use crate::{Client, Inputs, cli, master, stop_requested, worker};

/// An unsatisfied requirement would otherwise leave the run waiting
/// forever, since this worker is the only one that can join.
fn check_placement(dag: &Dag, worker: &WorkerConfig) -> Result<()> {
    let slots = worker.slots();
    for task in &dag.tasks {
        ensure!(
            task.slots <= slots,
            "task `{}` needs {} slots. Use --slots {} to offer that capacity",
            task.name,
            task.slots,
            task.slots
        );
        for label in &task.labels {
            ensure!(
                worker.labels.contains(label),
                "task `{}` needs label `{label}`. Use --label {label} if this machine provides it",
                task.name
            );
        }
    }
    Ok(())
}

/// The loopback listeners use private credentials too: another process
/// on a shared machine must not be able to submit commands to this worker.
pub(crate) async fn run(
    file: &Path,
    inputs: &Inputs,
    slots: Option<u32>,
    labels: Vec<String>,
) -> Result<()> {
    let dir = tempfile::Builder::new()
        .prefix("lwwo-")
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()?;
    let worker_dir = dir.path().join("worker");
    let worker = WorkerConfig {
        name: Some("local".to_owned()),
        data_dir: worker_dir.clone(),
        token_file: Some(dir.path().join("join.token")),
        slots,
        labels,
        kill_grace: Dur(Duration::from_secs(2)),
        ..WorkerConfig::default()
    };
    let yaml =
        std::fs::read_to_string(file).with_context(|| format!("cannot read {}", file.display()))?;
    check_placement(&Dag::parse(&yaml)?, &worker)?;
    let mut config = MasterConfig {
        manual_only: true,
        ..MasterConfig::default()
    };
    config.storage.data_dir = dir.path().to_owned();
    config.api.listen = ([127, 0, 0, 1], 0).into();
    config.workers.listen = config.api.listen;
    let running = master::start(config, true).await?;
    let client = Client::connect(&ClientConfig {
        api: Some(running.api.to_string()),
        token: Some(std::fs::read_to_string(dir.path().join("admin.token"))?),
    })
    .await?;
    let services = async {
        tokio::select! {
            stopped = running.done => stopped.context("the local master crashed")??,
            stopped = worker::run(worker, running.workers.to_string(), true) => stopped?,
        }
        bail!("local services stopped before the run finished")
    };
    let result = tokio::select! {
        stopped = services => stopped,
        () = stop_requested() => Err(anyhow::anyhow!("local run interrupted")),
        result = execute(&client, &yaml, inputs) => result,
    };
    // At this point the foreground worker can receive no more assignments.
    // Keep journals available until any outstanding shims have stopped.
    if result.is_err() && !worker::stop_local(&worker_dir).await {
        eprintln!(
            "lwwo: waiting for task cleanup took too long, journals kept in {}",
            dir.keep().display()
        );
    }
    result
}

async fn execute(client: &Client, yaml: &str, inputs: &Inputs) -> Result<()> {
    let applied = client.post_text("/dags", yaml).await?;
    let name = applied["name"].as_str().context("missing DAG name")?;
    tokio::time::timeout(Duration::from_secs(15), worker_ready(client))
        .await
        .context("the local worker did not connect within 15s")??;
    let started = cli::trigger(client, name, inputs).await?;
    let id = started["id"].as_str().context("missing run id")?;
    writeln!(std::io::stdout(), "{name}  {id}")?;
    let detail = cli::follow_run(client, id, None, Some(Output::default())).await?;
    if let Some(problem) = detail["run"]["problem"].as_str() {
        bail!("{name}: {problem}");
    }
    let state = detail["run"]["state"]
        .as_str()
        .context("missing run state")?;
    ensure!(state == "success", "{name}: {state}");
    writeln!(std::io::stdout(), "{name}: {state}")?;
    Ok(())
}

async fn worker_ready(client: &Client) -> Result<()> {
    let mut changes = client.stream("/events").await?;
    while client.get("/status").await?["workers"] == 0 {
        changes.chunk().await?.context("the event stream closed")?;
    }
    Ok(())
}

/// Each attempt's log is complete when its outcome reaches the master.
/// A single event may stand for several attempts, including retries.
#[derive(Default)]
pub(crate) struct Output {
    shown: HashSet<(String, u32)>,
}

impl Output {
    pub(crate) async fn print(&mut self, client: &Client, id: &str, detail: &Value) -> Result<()> {
        for attempt in detail["attempts"].as_array().context("missing attempts")? {
            let Some(outcome) = attempt["outcome"].as_str() else {
                continue;
            };
            let task = attempt["task"].as_str().context("missing task name")?;
            let number = u32::try_from(
                attempt["attempt"]
                    .as_u64()
                    .context("missing attempt number")?,
            )?;
            if self.shown.insert((task.to_owned(), number)) {
                writeln!(std::io::stdout(), "  {task} · attempt {number} · {outcome}")?;
                cli::logs(client, id, task, Some(number), false).await?;
            }
        }
        if detail["tasks"]
            .as_array()
            .is_some_and(|tasks| tasks.iter().any(|t| t["waiting"].is_string()))
        {
            let workers = client.get("/workers").await?;
            ensure!(
                workers[0]["accepting"] != false,
                "local worker stopped accepting tasks. Check available disk space and memory"
            );
        }
        Ok(())
    }
}
