//! Offline DAG validation and schedule previews.

use std::fmt::Write as _;
use std::path::PathBuf;

use anyhow::{Context, Result, ensure};
use lwwo_core::time::Timestamp;

use crate::config::{DagsConfig, Defaults};
use crate::dsl::Dag;
use crate::util::now;

/// Checks every file, taking the same reference time for all previews.
pub(crate) fn files(paths: &[PathBuf], next: u8) -> Result<()> {
    let after = now();
    let mut errors = Vec::new();
    for path in paths {
        let report = std::fs::read_to_string(path)
            .context("cannot read file")
            .and_then(|yaml| describe(&yaml, next, after));
        match report {
            Ok(report) => print!("{}: {report}", path.display()),
            Err(error) => errors.push(format!("{}: {error:#}", path.display())),
        }
    }
    ensure!(errors.is_empty(), "{}", errors.join("\n"));
    Ok(())
}

fn describe(yaml: &str, next: u8, mut after: Timestamp) -> Result<String> {
    let dag = Dag::parse(yaml)?;
    let count = dag.tasks.len();
    let unit = if count == 1 { "task" } else { "tasks" };
    let mut report = format!("OK  {} ({count} {unit})\n", dag.name);
    for task in &dag.tasks {
        write!(report, "  {}", task.name)?;
        if !task.needs.is_empty() {
            write!(report, " <- {}", task.needs.join(", "))?;
        }
        report.push('\n');
    }
    let Some(cron) = &dag.schedule else {
        report.push_str("  schedule: manual\n");
        return Ok(report);
    };

    // The master can override its default zone. Offline checks have only
    // the file and the built-in default, so make that assumption visible.
    let default_zone = DagsConfig::default().default_timezone;
    let zone_name = dag.timezone.as_deref().unwrap_or(&default_zone);
    let assumed = if dag.timezone.is_none() {
        " assumed"
    } else {
        ""
    };
    writeln!(report, "  schedule: {cron} ({zone_name}{assumed})")?;
    if next > 0 {
        let schedule = dag
            .schedule(&Defaults::default(), &default_zone)?
            .context("missing schedule")?;
        let zone = dag.zone(&default_zone)?;
        for _ in 0..next {
            let Some(fire) = schedule.next_fire(after) else {
                report.push_str("  next: no future occurrence\n");
                break;
            };
            writeln!(report, "  next: {}", zone.rfc3339(fire.as_millis()))?;
            after = fire;
        }
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manual_dag_lists_dependencies_without_running_or_printing_commands() {
        let yaml = "name: batch\ntasks:\n  b: {run: [secret], needs: [a]}\n  a: {run: [secret]}";
        assert_eq!(
            describe(yaml, 3, Timestamp::from_millis(0)).unwrap(),
            "OK  batch (2 tasks)\n  a\n  b <- a\n  schedule: manual\n"
        );
    }

    #[test]
    fn preview_uses_the_same_spring_forward_rule_as_the_master() {
        let yaml = "name: batch\nschedule: '30 2 * * *'\ntimezone: Europe/Rome\ntasks:\n  a: {run: [echo]}";
        let start = "2026-03-28T12:00:00Z".parse::<jiff::Timestamp>().unwrap();
        let after = Timestamp::from_millis(start.as_millisecond());
        assert!(
            describe(yaml, 2, after).unwrap().ends_with(
                "  next: 2026-03-29T03:00:00+02:00\n  next: 2026-03-30T02:30:00+02:00\n"
            )
        );
    }

    #[test]
    fn preview_identifies_the_assumed_zone_and_an_impossible_date() {
        let yaml = "name: batch\nschedule: '0 0 31 2 *'\ntasks:\n  a: {run: [echo]}";
        let report = describe(yaml, 1, Timestamp::from_millis(0)).unwrap();
        assert!(
            report
                .ends_with("  schedule: 0 0 31 2 * (UTC assumed)\n  next: no future occurrence\n")
        );
    }
}
