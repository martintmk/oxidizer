// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

use std::collections::BTreeMap;
use std::time::Duration;

use super::super::analyzer::Hotspot;
use super::super::formatting::{format_count, format_prose_duration};
use super::super::model::*;
use crate::runtime::RuntimeSnapshot;

#[derive(Debug)]
/// Detects async and blocking runtime delays.
pub struct RuntimeDetector;

impl Hotspot for RuntimeDetector {
    fn name(&self) -> &'static str {
        "runtime"
    }
    fn analyze(&self, model: Model<'_>, config: &Config, findings: &mut Vec<Finding>) {
        runtime_findings(model.runtime, config, findings);
    }
}

fn runtime_findings(runtime: &RuntimeSnapshot, config: &Config, findings: &mut Vec<Finding>) {
    slow_poll_task_findings(runtime, config, findings);
    scheduling_delay_findings(runtime, config, findings);

    let mut asynchronous = runtime
        .asynchronous_groups
        .iter()
        .filter_map(|group| {
            let max_poll = group.poll_time.maximum?;
            let location = group.spawned_at.as_deref()?;
            config
                .is_long_async_poll(max_poll, group.poll_samples.len())
                .then_some((group, location, max_poll))
        })
        .collect::<Vec<_>>();
    asynchronous.sort_unstable_by_key(|(_, _, max_poll)| std::cmp::Reverse(*max_poll));
    for (group, location, max_poll) in asynchronous.into_iter().take(config.max_category_findings) {
        let severity = if max_poll >= config.very_long_async_poll {
            Severity::High
        } else {
            Severity::Medium
        };
        let evidence = format!(
            "{} polls, {} average, {} maximum",
            format_count(group.polls),
            group.poll_time.mean().map_or_else(|| "-".into(), format_prose_duration),
            format_prose_duration(max_poll)
        );
        findings.push(Finding {
            severity,
            category: Category::AsyncRuntime,
            title: "Long async task polls".into(),
            evidence: evidence.clone(),
            location: location.into(),
            explanation: "A long poll occupies an async worker and delays unrelated ready tasks on that worker.".into(),
            agent_instruction: format!(
                "At {location}, shorten async poll execution ({evidence}). Move blocking or CPU-heavy work to the blocking pool, or split bounded \
                 work into smaller state-machine steps. Do not add unconditional yield loops that keep the same blocking work. Add a focused \
                 runtime test or benchmark and compare maximum poll duration."
            ),
            score: duration_nanos(max_poll),
        });
    }

    let mut blocking = runtime
        .blocking_groups
        .iter()
        .filter_map(|group| {
            let max_queue = group.queue_time.maximum?;
            let location = group.spawned_at.as_deref()?;
            config
                .is_long_blocking_queue(max_queue, group.executions)
                .then_some((group, location, max_queue))
        })
        .collect::<Vec<_>>();
    blocking.sort_unstable_by_key(|(_, _, max_queue)| std::cmp::Reverse(*max_queue));
    for (group, location, max_queue) in blocking.into_iter().take(config.max_category_findings) {
        let max_execution = group.execution_time.maximum.unwrap_or_default();
        let severity = if max_queue >= config.very_long_blocking_queue || max_execution >= Duration::from_secs(1) {
            Severity::High
        } else {
            Severity::Medium
        };
        let evidence = format!(
            "{} runs, {} average queue, {} maximum queue, {} maximum execution",
            format_count(group.executions),
            group.queue_time.mean().map_or_else(|| "-".into(), format_prose_duration),
            format_prose_duration(max_queue),
            group.execution_time.maximum.map_or_else(|| "-".into(), format_prose_duration)
        );
        let execution_advice = if config.is_long_blocking_execution(max_execution) {
            " Reduce callback duration or split large batches before increasing pool size."
        } else {
            " Reduce burst concurrency or batch submissions before increasing pool size."
        };
        findings.push(Finding {
            severity,
            category: Category::BlockingRuntime,
            title: "Blocking pool queue delay".into(),
            evidence: evidence.clone(),
            location: location.into(),
            explanation: "Blocking tasks waited before execution, which can delay every caller that depends on the shared pool.".into(),
            agent_instruction: format!(
                "At {location}, reduce blocking pool queue delay ({evidence}).{execution_advice} Preserve cancellation and error behavior. Add a \
                 focused load test and compare average and maximum queue duration."
            ),
            score: duration_nanos(max_queue),
        });
    }
}

fn scheduling_delay_findings(runtime: &RuntimeSnapshot, config: &Config, findings: &mut Vec<Finding>) {
    let mut scheduling = runtime
        .asynchronous_groups
        .iter()
        .filter_map(|group| {
            let max_delay = group.ready_time.maximum?;
            let location = group.spawned_at.as_deref()?;
            config
                .is_long_scheduling_delay(max_delay, group.ready_samples.len())
                .then_some((group, location, max_delay))
        })
        .collect::<Vec<_>>();
    scheduling.sort_unstable_by_key(|(_, _, max_delay)| std::cmp::Reverse(*max_delay));
    for (group, location, max_delay) in scheduling.into_iter().take(config.max_category_findings) {
        let severity = if max_delay >= config.very_long_async_poll {
            Severity::High
        } else {
            Severity::Medium
        };
        let evidence = format!(
            "{} samples, {} average, {} maximum",
            format_count(u64::try_from(group.ready_samples.len()).unwrap_or(u64::MAX)),
            group.ready_time.mean().map_or_else(|| "-".into(), format_prose_duration),
            format_prose_duration(max_delay)
        );
        findings.push(Finding {
            severity,
            category: Category::AsyncRuntime,
            title: "Long async scheduling delays".into(),
            evidence: evidence.clone(),
            location: location.into(),
            explanation: "A ready task waited too long before an async worker started its next poll.".into(),
            agent_instruction: format!(
                "At {location}, reduce async scheduling delay ({evidence}). Look for long polls, blocking work, or worker saturation. Preserve task \
                 behavior and cancellation. Add a focused runtime test and compare maximum scheduling delay."
            ),
            score: duration_nanos(max_delay),
        });
    }
}

#[derive(Default)]
struct SlowPollTask {
    runtime_id: u64,
    task_id: u64,
    location: Option<String>,
    tracked_polls: u64,
    slow_polls: u64,
    max_poll: Duration,
}

fn slow_poll_task_findings(runtime: &RuntimeSnapshot, config: &Config, findings: &mut Vec<Finding>) {
    let mut tasks = BTreeMap::<(u64, u64), SlowPollTask>::new();
    for task in runtime.workers.iter().flat_map(|worker| &worker.tasks) {
        let candidate = tasks.entry((task.runtime_id, task.task_id)).or_insert_with(|| SlowPollTask {
            runtime_id: task.runtime_id,
            task_id: task.task_id,
            location: task.spawned_at.clone(),
            ..SlowPollTask::default()
        });
        if candidate.location.is_none() {
            candidate.location.clone_from(&task.spawned_at);
        }
        candidate.tracked_polls = candidate
            .tracked_polls
            .saturating_add(u64::try_from(task.metrics.poll_samples.len()).unwrap_or(u64::MAX));
        candidate.slow_polls = candidate.slow_polls.saturating_add(
            u64::try_from(
                task.metrics
                    .poll_samples
                    .iter()
                    .filter(|duration| **duration > config.slow_task_poll)
                    .count(),
            )
            .unwrap_or(u64::MAX),
        );
        candidate.max_poll = candidate
            .max_poll
            .max(task.metrics.poll_samples.iter().copied().max().unwrap_or_default());
    }
    let mut candidates = tasks
        .into_values()
        .filter(|task| frequent_slow_polls(task.slow_polls, task.tracked_polls, config.slow_task_poll_percent))
        .collect::<Vec<_>>();
    candidates.sort_unstable_by(|left, right| {
        (u128::from(right.slow_polls) * u128::from(left.tracked_polls))
            .cmp(&(u128::from(left.slow_polls) * u128::from(right.tracked_polls)))
            .then_with(|| right.slow_polls.cmp(&left.slow_polls))
            .then_with(|| right.max_poll.cmp(&left.max_poll))
            .then_with(|| left.task_id.cmp(&right.task_id))
    });
    for task in candidates.into_iter().take(config.max_slow_poll_task_findings) {
        let tenths = u128::from(task.slow_polls).saturating_mul(1_000) / u128::from(task.tracked_polls);
        let evidence = format!(
            "{} of {} tracked polls ({}.{:01}%) exceeded {}; maximum {}",
            format_count(task.slow_polls),
            format_count(task.tracked_polls),
            tenths / 10,
            tenths % 10,
            format_prose_duration(config.slow_task_poll),
            format_prose_duration(task.max_poll),
        );
        let location = task
            .location
            .unwrap_or_else(|| format!("runtime #{} task #{}", task.runtime_id, task.task_id));
        let severity = if u128::from(task.slow_polls) * 2 >= u128::from(task.tracked_polls) && task.max_poll >= config.long_async_poll {
            Severity::High
        } else {
            Severity::Medium
        };
        let ratio_score = u64::try_from(tenths).unwrap_or(u64::MAX);
        findings.push(Finding {
            severity,
            category: Category::AsyncRuntime,
            title: format!("Async task #{} has frequent slow polls", task.task_id),
            evidence: evidence.clone(),
            location: location.clone(),
            explanation: "Frequent long polls occupy an async worker and can delay unrelated ready tasks.".into(),
            agent_instruction: format!(
                "At {location}, reduce slow polls for async task #{} ({evidence}). Move blocking or CPU-heavy work to the blocking pool, or split \
                 bounded work into smaller state-machine steps. Preserve task behavior and cancellation. Add a focused runtime test or benchmark \
                 and compare the percentage of polls above {}.",
                task.task_id,
                format_prose_duration(config.slow_task_poll),
            ),
            score: ratio_score
                .saturating_mul(1_000_000_000)
                .saturating_add(duration_nanos(task.max_poll)),
        });
    }
}

/// Returns whether one task has frequent slow polls under the default configuration.
#[must_use]
pub fn frequent_slow_poll_samples(samples: &[Duration]) -> bool {
    let config = Config::default();
    let tracked = u64::try_from(samples.len()).unwrap_or(u64::MAX);
    let slow = u64::try_from(samples.iter().filter(|duration| **duration > config.slow_task_poll).count()).unwrap_or(u64::MAX);
    frequent_slow_polls(slow, tracked, config.slow_task_poll_percent)
}

fn frequent_slow_polls(slow: u64, tracked: u64, percent: u64) -> bool {
    tracked != 0 && u128::from(slow) * 100 > u128::from(tracked) * u128::from(percent)
}

/// Returns whether an async poll is long under the default configuration.
#[must_use]
pub fn long_async_poll(max_poll: Duration, samples: usize) -> bool {
    Config::default().is_long_async_poll(max_poll, samples)
}

/// Returns whether a scheduling delay is long under the default configuration.
#[must_use]
pub fn long_scheduling_delay(max_delay: Duration, samples: usize) -> bool {
    Config::default().is_long_scheduling_delay(max_delay, samples)
}

/// Returns whether a blocking queue delay is long under the default configuration.
#[must_use]
pub fn long_blocking_queue(max_queue: Duration, executions: u64) -> bool {
    Config::default().is_long_blocking_queue(max_queue, executions)
}

/// Returns whether a blocking execution is long under the default configuration.
#[must_use]
pub fn long_blocking_execution(execution: Duration) -> bool {
    Config::default().is_long_blocking_execution(execution)
}

fn duration_nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}
