// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

#![expect(
    missing_docs,
    reason = "extracted field-based runtime records retain their existing self-describing compatibility surface"
)]

//! Runtime rows aggregate retained events, never the source's lifetime counters.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use seismograph::recorder::event::{EventKind, Events};
use seismograph_runtime::snapshot::{Snapshot, WorkerState};

pub use crate::runtime_state::{AsynchronousTask, BlockingTask, Runtime, RuntimeModel, Task, TaskKind, TaskPoll, TaskState, Worker};
use crate::stack::{AllocationStackFilter, primitive_stack};
use crate::timeline::{ExecutionMetrics, Interval, TimeWindow, union};

/// A bounded, common axis keeps old source metadata from stretching a chart over
/// the process lifetime. Ages retain their full value independently of this cap.
const MAX_WINDOW_NANOS: u64 = 60_000_000_000;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RuntimeSnapshot {
    pub total_events: u64,
    pub retained_events: u64,
    pub lost_events: u64,
    pub runtime_events: u64,
    pub source_present: bool,
    pub runtimes: Vec<RuntimeSummary>,
    pub workers: Vec<RuntimeWorkerSummary>,
    pub asynchronous_groups: Vec<AsynchronousTaskGroupSummary>,
    pub blocking_groups: Vec<BlockingTaskGroupSummary>,
    pub unclassified_tasks: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RuntimeSummary {
    pub runtime_id: u64,
    pub name: String,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct TaskOutcomeSummary {
    pub tasks: u64,
    pub active: u64,
    pub completed: u64,
    pub canceled: u64,
    pub panicked: u64,
    pub workers: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct DurationSummary {
    pub samples: u64,
    pub total: Duration,
    pub maximum: Option<Duration>,
}

impl DurationSummary {
    #[must_use]
    pub fn mean(&self) -> Option<Duration> {
        (self.samples != 0).then(|| duration_from_nanos(self.total.as_nanos() / u128::from(self.samples)))
    }

    fn observe(&mut self, value: Option<Duration>) {
        let Some(value) = value else { return };
        self.samples = self.samples.saturating_add(1);
        self.total = self.total.saturating_add(value);
        self.maximum = Some(self.maximum.map_or(value, |maximum| maximum.max(value)));
    }
}

fn duration_from_nanos(nanos: u128) -> Duration {
    const NANOS_PER_SECOND: u128 = 1_000_000_000;
    let seconds = u64::try_from(nanos / NANOS_PER_SECOND).unwrap_or(u64::MAX);
    let subsecond = u32::try_from(nanos % NANOS_PER_SECOND).expect("nanosecond remainder is less than one second");
    Duration::new(seconds, subsecond)
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct AsynchronousTaskGroupSummary {
    pub runtime_id: u64,
    pub worker_id: Option<u64>,
    pub type_descriptor_id: Option<u64>,
    pub spawned_at: Option<String>,
    pub body_size_bytes: Option<u64>,
    pub outcomes: TaskOutcomeSummary,
    pub polls: u64,
    pub ready_time: DurationSummary,
    pub poll_time: DurationSummary,
    pub ready_samples: Vec<Duration>,
    pub poll_samples: Vec<Duration>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct BlockingTaskGroupSummary {
    pub runtime_id: u64,
    pub worker_id: Option<u64>,
    pub type_descriptor_id: Option<u64>,
    pub spawned_at: Option<String>,
    pub body_size_bytes: Option<u64>,
    pub outcomes: TaskOutcomeSummary,
    pub executions: u64,
    pub queue_time: DurationSummary,
    pub execution_time: DurationSummary,
    pub queue_samples: Vec<Duration>,
    pub execution_samples: Vec<Duration>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct BlockingWorkerSummary {
    pub executions: u64,
    pub succeeded: u64,
    pub canceled: u64,
    pub panicked: u64,
    pub queue_time: DurationSummary,
    pub execution_time: DurationSummary,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RuntimeWorkerSummary {
    pub runtime_id: u64,
    pub runtime_name: String,
    pub worker_id: Option<u64>,
    pub role: String,
    pub state: String,
    pub thread_id: Option<u64>,
    pub thread_name: String,
    pub current_task: Option<u64>,
    pub park_events: u64,
    pub unpark_events: u64,
    pub observed_tasks: usize,
    pub task_types: usize,
    pub metrics: ExecutionMetrics,
    pub blocking: BlockingWorkerSummary,
    pub scheduling_time: DurationSummary,
    pub scheduling_samples: Vec<Duration>,
    pub ready_time: DurationSummary,
    pub window: Option<TimeWindow>,
    pub tasks: Vec<RuntimeTaskSummary>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RuntimeTaskSummary {
    pub task_id: u64,
    pub runtime_id: u64,
    pub parent_id: Option<u64>,
    pub origin_worker_id: Option<u64>,
    pub type_descriptor_id: Option<u64>,
    pub future_size_bytes: Option<u64>,
    pub operations: u64,
    pub state: String,
    pub worker_ids: Vec<u64>,
    pub kind: RuntimeTaskKind,
    pub blocking: BlockingTaskSummary,
    pub spawned_at: Option<String>,
    pub spawn_stack: Vec<String>,
    pub metrics: ExecutionMetrics,
    pub activity: TaskActivitySummary,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum RuntimeTaskKind {
    Asynchronous,
    Blocking,
    #[default]
    Unknown,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct BlockingTaskSummary {
    pub started: bool,
    pub queue_duration: Option<Duration>,
    pub execution_duration: Option<Duration>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskActivitySummary {
    pub state: String,
    pub running_for: Option<Duration>,
    pub ready_for: Option<Duration>,
    pub poll_worker_id: Option<u64>,
    pub repoll_requested: bool,
}

impl Default for TaskActivitySummary {
    fn default() -> Self {
        Self {
            state: "Unknown".into(),
            running_for: None,
            ready_for: None,
            poll_worker_id: None,
            repoll_requested: false,
        }
    }
}

#[derive(Default)]
struct TaskBuilder {
    row: RuntimeTaskSummary,
    workers: BTreeSet<u64>,
    executed: BTreeSet<Option<u64>>,
    metrics: BTreeMap<Option<u64>, ExecutionMetrics>,
    ready: Vec<Interval>,
    ready_samples: Vec<Duration>,
    ready_at: Option<u64>,
    poll_scheduling_delays: BTreeMap<Option<u64>, Option<Duration>>,
    wake_samples: Vec<Duration>,
    unassigned_poll: Option<Interval>,
    matching_poll_workers: BTreeSet<u64>,
}

#[derive(Default)]
struct TaskOutcomeBuilder {
    summary: TaskOutcomeSummary,
    workers: BTreeSet<u64>,
}

impl TaskOutcomeBuilder {
    fn observe(&mut self, task: &Task, worker_id: Option<u64>) {
        self.summary.tasks = self.summary.tasks.saturating_add(1);
        match task.state {
            TaskState::Queued | TaskState::Running | TaskState::Waiting => {
                self.summary.active = self.summary.active.saturating_add(1);
            }
            TaskState::Completed => self.summary.completed = self.summary.completed.saturating_add(1),
            TaskState::Cancelled => self.summary.canceled = self.summary.canceled.saturating_add(1),
            TaskState::Panicked => self.summary.panicked = self.summary.panicked.saturating_add(1),
            _ => {}
        }
        self.workers.extend(worker_id);
    }

    fn finish(mut self) -> TaskOutcomeSummary {
        self.summary.workers = u64::try_from(self.workers.len()).unwrap_or(u64::MAX);
        self.summary
    }
}

#[derive(Default)]
struct AsynchronousTaskGroupBuilder {
    outcomes: TaskOutcomeBuilder,
    body_sizes: BTreeSet<u64>,
    polls: u64,
    ready_time: DurationSummary,
    poll_time: DurationSummary,
    ready_samples: Vec<Duration>,
    poll_samples: Vec<Duration>,
}

#[derive(Default)]
struct BlockingTaskGroupBuilder {
    outcomes: TaskOutcomeBuilder,
    body_sizes: BTreeSet<u64>,
    executions: u64,
    queue_time: DurationSummary,
    execution_time: DurationSummary,
    queue_samples: Vec<Duration>,
    execution_samples: Vec<Duration>,
}

fn observe_task_group(
    task: &Task,
    descriptor: Option<u64>,
    asynchronous_groups: &mut BTreeMap<(u64, Option<u64>, Option<u64>), AsynchronousTaskGroupBuilder>,
    blocking_groups: &mut BTreeMap<(u64, Option<u64>, Option<u64>), BlockingTaskGroupBuilder>,
    unclassified_tasks: &mut u64,
) {
    match &task.kind {
        TaskKind::Asynchronous(asynchronous) => {
            let workers = if task.workers.is_empty() {
                vec![None]
            } else {
                task.workers.iter().map(|worker| Some(worker.get())).collect()
            };
            for worker_id in workers {
                let group = asynchronous_groups
                    .entry((task.runtime_id.get(), worker_id, descriptor))
                    .or_default();
                group.outcomes.observe(task, worker_id);
                group.body_sizes.extend(task.body_size);
                for poll in asynchronous
                    .polls
                    .iter()
                    .filter(|poll| poll.worker.map(seismograph::recorder::runtime::WorkerId::get) == worker_id)
                {
                    group.polls = group.polls.saturating_add(1);
                    group.poll_time.observe(poll.duration);
                    if let Some(duration) = poll.duration {
                        group.poll_samples.push(duration);
                    }
                }
            }
        }
        TaskKind::Blocking(blocking) => {
            let worker_id = blocking.worker.map(seismograph::recorder::runtime::WorkerId::get);
            let group = blocking_groups.entry((task.runtime_id.get(), worker_id, descriptor)).or_default();
            group.outcomes.observe(task, worker_id);
            group.body_sizes.extend(task.body_size);
            group.executions = group.executions.saturating_add(u64::from(blocking.started_at.is_some()));
            group.queue_time.observe(blocking.queue_duration);
            group.execution_time.observe(blocking.duration);
            if let Some(duration) = blocking.queue_duration {
                group.queue_samples.push(duration);
            }
            if let Some(duration) = blocking.duration {
                group.execution_samples.push(duration);
            }
        }
        _ => {
            *unclassified_tasks = unclassified_tasks.saturating_add(1);
        }
    }
}

fn finish_task_groups(
    asynchronous_groups: BTreeMap<(u64, Option<u64>, Option<u64>), AsynchronousTaskGroupBuilder>,
    blocking_groups: BTreeMap<(u64, Option<u64>, Option<u64>), BlockingTaskGroupBuilder>,
    task_locations: &HashMap<u64, String>,
) -> (Vec<AsynchronousTaskGroupSummary>, Vec<BlockingTaskGroupSummary>) {
    let mut asynchronous = asynchronous_groups
        .into_iter()
        .map(
            |((runtime_id, worker_id, type_descriptor_id), group)| AsynchronousTaskGroupSummary {
                runtime_id,
                worker_id,
                type_descriptor_id,
                spawned_at: type_descriptor_id.and_then(|descriptor| task_locations.get(&descriptor).cloned()),
                body_size_bytes: only_value(&group.body_sizes),
                outcomes: group.outcomes.finish(),
                polls: group.polls,
                ready_time: group.ready_time,
                poll_time: group.poll_time,
                ready_samples: group.ready_samples,
                poll_samples: group.poll_samples,
            },
        )
        .collect::<Vec<_>>();
    asynchronous.sort_unstable_by_key(|group| {
        (
            std::cmp::Reverse(group.polls),
            std::cmp::Reverse(group.outcomes.tasks),
            group.runtime_id,
            group.worker_id.unwrap_or(u64::MAX),
            group.type_descriptor_id.unwrap_or(u64::MAX),
        )
    });
    let mut blocking = blocking_groups
        .into_iter()
        .map(|((runtime_id, worker_id, type_descriptor_id), group)| BlockingTaskGroupSummary {
            runtime_id,
            worker_id,
            type_descriptor_id,
            spawned_at: type_descriptor_id.and_then(|descriptor| task_locations.get(&descriptor).cloned()),
            body_size_bytes: only_value(&group.body_sizes),
            outcomes: group.outcomes.finish(),
            executions: group.executions,
            queue_time: group.queue_time,
            execution_time: group.execution_time,
            queue_samples: group.queue_samples,
            execution_samples: group.execution_samples,
        })
        .collect::<Vec<_>>();
    blocking.sort_unstable_by_key(|group| {
        (
            std::cmp::Reverse(group.executions),
            std::cmp::Reverse(group.outcomes.tasks),
            group.runtime_id,
            group.worker_id.unwrap_or(u64::MAX),
            group.type_descriptor_id.unwrap_or(u64::MAX),
        )
    });
    (asynchronous, blocking)
}

fn only_value(values: &BTreeSet<u64>) -> Option<u64> {
    if values.len() == 1 { values.first().copied() } else { None }
}

impl TaskBuilder {
    fn scheduling_delay_observed(&mut self, timestamp: u64, duration: u64) {
        self.ready_samples.push(Duration::from_nanos(duration));
        if timestamp != 0
            && let Some(start) = timestamp.checked_sub(duration)
        {
            self.ready.push(Interval { start, end: timestamp });
        }
    }

    fn poll_started(&mut self, worker_id: Option<u64>, timestamp: u64, duration: u64, flag: u64) {
        self.executed.insert(worker_id);
        if self.unassigned_poll.is_some_and(|poll| poll.start == timestamp)
            && let Some(worker_id) = worker_id
        {
            self.matching_poll_workers.insert(worker_id);
        }
        if timestamp == 0 {
            return;
        }
        let Some(start) = timestamp.checked_sub(duration) else { return };
        match flag {
            2 => {
                self.ready.push(Interval { start, end: timestamp });
                self.ready_samples.push(Duration::from_nanos(duration));
            }
            // Raw wake latency can include the preceding running poll.
            // Keep it useful, but never draw it as pure queue waiting.
            1 => self.wake_samples.push(Duration::from_nanos(duration)),
            _ => {}
        }
    }
}

type Workers = BTreeMap<(u64, Option<u64>), RuntimeWorkerSummary>;

fn observe_ready_delay(
    runtime_id: u64,
    worker_id: Option<u64>,
    descriptor: Option<u64>,
    duration: u64,
    workers: &mut Workers,
    groups: &mut BTreeMap<(u64, Option<u64>, Option<u64>), AsynchronousTaskGroupBuilder>,
) {
    let worker = workers
        .entry((runtime_id, worker_id))
        .or_insert_with(|| worker_row(runtime_id, worker_id));
    worker.ready_time.observe(Some(Duration::from_nanos(duration)));
    worker.scheduling_time.observe(Some(Duration::from_nanos(duration)));
    worker.scheduling_samples.push(Duration::from_nanos(duration));
    let group = groups.entry((runtime_id, worker_id, descriptor)).or_default();
    group.ready_time.observe(Some(Duration::from_nanos(duration)));
    group.ready_samples.push(Duration::from_nanos(duration));
}

#[derive(Default)]
struct RuntimeSeed {
    runtimes: Vec<RuntimeSummary>,
    workers: Workers,
    tasks: BTreeMap<(u64, u64), TaskBuilder>,
    asynchronous_groups: BTreeMap<(u64, Option<u64>, Option<u64>), AsynchronousTaskGroupBuilder>,
    blocking_groups: BTreeMap<(u64, Option<u64>, Option<u64>), BlockingTaskGroupBuilder>,
    task_locations: HashMap<u64, String>,
    asynchronous_worker_types: BTreeMap<(u64, u64), BTreeSet<Option<u64>>>,
    blocking_worker_types: BTreeMap<(u64, u64), BTreeSet<Option<u64>>>,
    unclassified_tasks: u64,
}

#[expect(
    clippy::too_many_lines,
    reason = "runtime source metadata and retained event evidence are seeded together so partial task identities stay consistent"
)]
fn seed_runtime_model(events: &Events, source: Option<&Snapshot>) -> RuntimeSeed {
    let mut seed = RuntimeSeed::default();
    for location in source.into_iter().flat_map(|source| &source.task_locations) {
        seed.task_locations.insert(
            location.type_descriptor.get(),
            format!("{}:{}:{}", location.file, location.line, location.column),
        );
    }
    for runtime in source.into_iter().flat_map(|source| &source.runtimes) {
        for location in &runtime.task_locations {
            let spawned_at = format!("{}:{}:{}", location.file, location.line, location.column);
            seed.task_locations.insert(location.type_descriptor.get(), spawned_at);
        }
    }
    for runtime in RuntimeModel::from_events(events, source).runtimes {
        seed.runtimes.push(RuntimeSummary {
            runtime_id: runtime.id.get(),
            name: runtime.name.clone(),
        });
        for worker in runtime.workers {
            seed.workers.insert(
                (runtime.id.get(), Some(worker.id.get())),
                RuntimeWorkerSummary {
                    runtime_id: runtime.id.get(),
                    runtime_name: runtime.name.clone(),
                    worker_id: Some(worker.id.get()),
                    role: worker.role.map_or_else(|| "Unknown".into(), |role| format!("{role:?}")),
                    state: worker_state(worker.state),
                    thread_id: worker.thread_id.map(seismograph::recorder::thread::ThreadId::get),
                    current_task: worker.current_task.map(seismograph::recorder::runtime::TaskId::get),
                    ..RuntimeWorkerSummary::default()
                },
            );
        }
        for task in runtime.tasks {
            let descriptor = task.type_descriptor.map(seismograph::recorder::runtime::TypeDescriptorId::get);
            observe_task_group(
                &task,
                descriptor,
                &mut seed.asynchronous_groups,
                &mut seed.blocking_groups,
                &mut seed.unclassified_tasks,
            );
            let key = (task.runtime_id.get(), task.id.get());
            match &task.kind {
                TaskKind::Asynchronous(_) => {
                    for worker in &task.workers {
                        seed.asynchronous_worker_types
                            .entry((task.runtime_id.get(), worker.get()))
                            .or_default()
                            .insert(descriptor);
                    }
                }
                TaskKind::Blocking(blocking) => {
                    if let Some(worker) = blocking.worker {
                        seed.blocking_worker_types
                            .entry((task.runtime_id.get(), worker.get()))
                            .or_default()
                            .insert(descriptor);
                        let summary = &mut seed
                            .workers
                            .entry((task.runtime_id.get(), Some(worker.get())))
                            .or_insert_with(|| worker_row(task.runtime_id.get(), Some(worker.get())))
                            .blocking;
                        summary.executions = summary.executions.saturating_add(u64::from(blocking.started_at.is_some()));
                        summary.queue_time.observe(blocking.queue_duration);
                        summary.execution_time.observe(blocking.duration);
                        match task.state {
                            TaskState::Completed => summary.succeeded = summary.succeeded.saturating_add(1),
                            TaskState::Cancelled => summary.canceled = summary.canceled.saturating_add(1),
                            TaskState::Panicked => summary.panicked = summary.panicked.saturating_add(1),
                            _ => {}
                        }
                    }
                }
                _ => {}
            }
            let mut builder = TaskBuilder {
                row: RuntimeTaskSummary {
                    task_id: task.id.get(),
                    runtime_id: task.runtime_id.get(),
                    parent_id: task.parent.map(seismograph::recorder::runtime::TaskId::get),
                    origin_worker_id: task.origin_worker.map(seismograph::recorder::runtime::WorkerId::get),
                    type_descriptor_id: task.type_descriptor.map(seismograph::recorder::runtime::TypeDescriptorId::get),
                    future_size_bytes: task.body_size,
                    state: task_state(task.state).into(),
                    worker_ids: task.workers.iter().map(|worker| worker.get()).collect(),
                    kind: match &task.kind {
                        TaskKind::Asynchronous(_) => RuntimeTaskKind::Asynchronous,
                        TaskKind::Blocking(_) => RuntimeTaskKind::Blocking,
                        _ => RuntimeTaskKind::Unknown,
                    },
                    blocking: match &task.kind {
                        TaskKind::Blocking(blocking) => BlockingTaskSummary {
                            started: blocking.started_at.is_some(),
                            queue_duration: blocking.queue_duration,
                            execution_duration: blocking.duration,
                        },
                        _ => BlockingTaskSummary::default(),
                    },
                    spawned_at: descriptor.and_then(|descriptor| seed.task_locations.get(&descriptor).cloned()),
                    ..RuntimeTaskSummary::default()
                },
                ..TaskBuilder::default()
            };
            builder.row.activity.state.clone_from(&builder.row.state);
            builder
                .workers
                .extend(task.workers.into_iter().map(seismograph::recorder::runtime::WorkerId::get));
            seed.tasks.insert(key, builder);
        }
    }
    for (worker, types) in seed.asynchronous_worker_types.iter().chain(&seed.blocking_worker_types) {
        if let Some(summary) = seed.workers.get_mut(&(worker.0, Some(worker.1))) {
            summary.task_types = types.len();
        }
    }
    seed
}

const fn task_state(state: TaskState) -> &'static str {
    match state {
        TaskState::Queued => "Ready",
        TaskState::Running => "Running",
        TaskState::Waiting => "Waiting",
        TaskState::Completed => "Completed",
        TaskState::Cancelled => "Canceled",
        TaskState::Panicked => "Panicked",
        _ => "Unknown",
    }
}

impl RuntimeSnapshot {
    #[must_use]
    pub fn selected_runtime(&self, selected: usize) -> Option<&RuntimeSummary> {
        self.runtimes.get(selected.min(self.runtimes.len().saturating_sub(1)))
    }

    #[must_use]
    pub fn tasks_for_group(
        &self,
        runtime_id: u64,
        worker_id: Option<u64>,
        type_descriptor_id: Option<u64>,
        kind: RuntimeTaskKind,
    ) -> Vec<&RuntimeTaskSummary> {
        let mut tasks = BTreeMap::new();
        for task in self
            .workers
            .iter()
            .filter(|worker| worker.runtime_id == runtime_id)
            .flat_map(|worker| &worker.tasks)
            .filter(|task| task.type_descriptor_id == type_descriptor_id && task.kind == kind)
            .filter(|task| worker_id.is_none() || task.worker_ids.first().copied() == worker_id)
        {
            tasks.entry(task.task_id).or_insert(task);
        }
        tasks.into_values().collect()
    }

    #[expect(
        clippy::too_many_lines,
        reason = "runtime event projection keeps task and aggregate updates in one ordered pass"
    )]
    pub fn from_events(events: &Events, source: Option<&Snapshot>, addresses: &[seismograph_rallocator::callers::AddressLookup]) -> Self {
        let lookups = addresses.iter().map(|lookup| (lookup.address, lookup)).collect::<HashMap<_, _>>();
        let thread_names = runtime_thread_names(events);
        let RuntimeSeed {
            runtimes,
            mut workers,
            mut tasks,
            mut asynchronous_groups,
            blocking_groups,
            task_locations,
            unclassified_tasks,
            ..
        } = seed_runtime_model(events, source);
        for event in &events.events {
            let Some(runtime) = event.runtime() else { continue };
            let runtime_id = runtime.runtime_id.get();
            let worker_id = runtime.worker_id.map(seismograph::recorder::runtime::WorkerId::get);
            // Queue origins and ready notifiers are not execution workers.
            let executor_worker_id =
                worker_id.filter(|_| !matches!(event.kind, EventKind::TaskSpawned | EventKind::TaskEnqueued | EventKind::TaskReady));
            if let Some(worker_id) = executor_worker_id {
                observe_worker_event(&mut workers, runtime_id, worker_id, event.kind);
            }

            let Some(task_id) = runtime_task_id(event.kind, runtime.subject_id, runtime.related_id) else {
                continue;
            };
            let task = tasks.entry((runtime_id, task_id)).or_default();
            task.row.task_id = task_id;
            task.row.runtime_id = runtime_id;
            if task.row.state.is_empty() {
                task.row.state = "Unknown".into();
            }
            if let Some(worker_id) = executor_worker_id {
                task.workers.insert(worker_id);
            }
            let timestamp = event.timestamp.ticks();
            let scheduling_delay = match event.kind {
                EventKind::TaskSpawned | EventKind::TaskEnqueued => {
                    if task.row.spawn_stack.is_empty() {
                        let stack = event.call_stack.iter().map(|address| address.get()).collect::<Vec<_>>();
                        task.row.spawn_stack = primitive_stack(&stack, &lookups, AllocationStackFilter::All);
                    }
                    None
                }
                EventKind::TaskReady => {
                    task.ready_at = Some(timestamp);
                    None
                }
                EventKind::TaskPollStarted => {
                    let delay = task
                        .ready_at
                        .take()
                        .and_then(|ready_at| timestamp.checked_sub(ready_at))
                        .or_else(|| (runtime.value_1 == 2).then_some(runtime.value_0));
                    if let Some(delay) = delay {
                        task.scheduling_delay_observed(timestamp, delay);
                        task.poll_scheduling_delays.insert(worker_id, Some(Duration::from_nanos(delay)));
                    } else {
                        task.poll_scheduling_delays.entry(worker_id).or_insert(None);
                    }
                    task.poll_started(
                        worker_id,
                        timestamp,
                        runtime.value_0,
                        if delay.is_some() { 0 } else { runtime.value_1 },
                    );
                    delay
                }
                EventKind::TaskMaterialized if task.row.kind == RuntimeTaskKind::Asynchronous => {
                    task.scheduling_delay_observed(timestamp, runtime.value_0);
                    task.poll_scheduling_delays
                        .insert(worker_id, Some(Duration::from_nanos(runtime.value_0)));
                    Some(runtime.value_0)
                }
                EventKind::TaskPollFinished => {
                    task.executed.insert(worker_id);
                    let scheduling_delay = task.poll_scheduling_delays.remove(&worker_id).flatten();
                    let metrics = task.metrics.entry(worker_id).or_default();
                    metrics.poll_samples.push(Duration::from_nanos(runtime.value_0));
                    if timestamp != 0
                        && let Some(start) = timestamp.checked_sub(runtime.value_0)
                    {
                        let poll = Interval { start, end: timestamp };
                        metrics.polls.push(poll);
                        metrics.poll_executions.push(crate::timeline::PollExecution {
                            interval: poll,
                            scheduling_delay,
                        });
                    }
                    None
                }
                _ => None,
            };
            if let Some(scheduling_delay) = scheduling_delay {
                observe_ready_delay(
                    runtime_id,
                    worker_id,
                    task.row.type_descriptor_id,
                    scheduling_delay,
                    &mut workers,
                    &mut asynchronous_groups,
                );
            }
        }
        distribute_tasks(&mut workers, tasks);
        let windows = display_windows(events, source);
        let (asynchronous_groups, blocking_groups) = finish_task_groups(asynchronous_groups, blocking_groups, &task_locations);
        let mut snapshot = Self {
            total_events: events.total_events,
            retained_events: u64::try_from(events.events.len()).unwrap_or(u64::MAX),
            lost_events: events.lost_events,
            runtime_events: u64::try_from(events.events.iter().filter(|event| event.runtime().is_some()).count()).unwrap_or(u64::MAX),
            source_present: source.is_some(),
            runtimes,
            workers: workers.into_values().collect(),
            asynchronous_groups,
            blocking_groups,
            unclassified_tasks,
        };
        for worker in &mut snapshot.workers {
            set_worker_thread_name(worker, &thread_names);
            if let Some(runtime) = source.and_then(|source| source.runtimes.iter().find(|runtime| runtime.id.get() == worker.runtime_id)) {
                worker.runtime_name.clone_from(&runtime.name);
            }
            worker.metrics.finish(windows.get(&worker.runtime_id).copied());
            for task in &mut worker.tasks {
                task.metrics.finish(windows.get(&worker.runtime_id).copied());
            }
        }
        snapshot.set_windows(&windows);
        snapshot
    }

    /// Filtering changes evidence, not the denominator of the displayed capture.
    pub fn set_windows(&mut self, windows: &BTreeMap<u64, TimeWindow>) {
        for worker in &mut self.workers {
            worker.window = windows.get(&worker.runtime_id).copied();
        }
    }
}

fn runtime_thread_names(events: &Events) -> HashMap<u64, &str> {
    events
        .threads
        .iter()
        .map(|thread| (thread.thread_id.get(), thread.name.as_str()))
        .collect()
}

fn set_worker_thread_name(worker: &mut RuntimeWorkerSummary, thread_names: &HashMap<u64, &str>) {
    worker.thread_name = worker
        .thread_id
        .and_then(|thread_id| thread_names.get(&thread_id).copied())
        .unwrap_or_default()
        .into();
}

fn observe_worker_event(workers: &mut Workers, runtime_id: u64, worker_id: u64, kind: EventKind) {
    let worker = workers
        .entry((runtime_id, Some(worker_id)))
        .or_insert_with(|| worker_row(runtime_id, Some(worker_id)));
    match kind {
        EventKind::WorkerParked => worker.park_events = worker.park_events.saturating_add(1),
        EventKind::WorkerUnparked => worker.unpark_events = worker.unpark_events.saturating_add(1),
        _ => {}
    }
}

fn distribute_tasks(workers: &mut Workers, tasks: BTreeMap<(u64, u64), TaskBuilder>) {
    for ((runtime_id, _), mut task) in tasks {
        if let Some(poll) = task.unassigned_poll
            && task.matching_poll_workers.len() == 1
            && let Some(worker) = task.matching_poll_workers.first().copied()
        {
            task.metrics.entry(Some(worker)).or_default().polls.push(poll);
            task.row.activity.poll_worker_id = Some(worker);
        }
        task.row.worker_ids = task.workers.iter().copied().collect();
        let mut assignments = task.workers.iter().copied().map(Some).collect::<BTreeSet<_>>();
        if assignments.is_empty() || task.metrics.contains_key(&None) || task.executed.contains(&None) {
            assignments.insert(None);
        }
        let ready: Arc<[Interval]> = union(&task.ready).into();
        let ready_samples: Arc<[Duration]> = task.ready_samples.into();
        let wake_samples: Arc<[Duration]> = task.wake_samples.into();
        for worker_id in assignments {
            let worker = workers
                .entry((runtime_id, worker_id))
                .or_insert_with(|| worker_row(runtime_id, worker_id));
            worker.observed_tasks += usize::from(task.executed.contains(&worker_id));
            let mut row = task.row.clone();
            row.metrics = task.metrics.remove(&worker_id).unwrap_or_default();
            row.metrics.ready = Arc::clone(&ready);
            row.metrics.ready_samples = Arc::clone(&ready_samples);
            row.metrics.wake_samples = Arc::clone(&wake_samples);
            worker.metrics.polls.extend_from_slice(&row.metrics.polls);
            worker.metrics.poll_executions.extend_from_slice(&row.metrics.poll_executions);
            worker.metrics.poll_samples.extend_from_slice(&row.metrics.poll_samples);
            worker.tasks.push(row);
        }
    }
}

fn worker_row(runtime_id: u64, worker_id: Option<u64>) -> RuntimeWorkerSummary {
    RuntimeWorkerSummary {
        runtime_id,
        runtime_name: format!("runtime #{runtime_id}"),
        worker_id,
        role: if worker_id.is_none() { "Unbound" } else { "Unknown" }.into(),
        state: "Unknown".into(),
        ..RuntimeWorkerSummary::default()
    }
}

fn worker_state(state: WorkerState) -> String {
    match state {
        WorkerState::Running => "Running",
        WorkerState::Parked => "Parked",
        WorkerState::Stopped => "Stopped",
        _ => "Unknown",
    }
    .into()
}

#[must_use]
pub fn display_windows(events: &Events, _source: Option<&Snapshot>) -> BTreeMap<u64, TimeWindow> {
    let mut bounds = BTreeMap::<u64, TimeWindow>::new();
    let mut observe = |runtime: u64, start: u64, end: u64| {
        if end == 0 {
            return;
        }
        if end.checked_sub(start).is_none() {
            return;
        }
        let window = bounds.entry(runtime).or_insert(TimeWindow { start, end });
        window.start = window.start.min(start);
        window.end = window.end.max(end);
    };
    for event in &events.events {
        if let Some(runtime) = event.runtime() {
            let end = event.timestamp.ticks();
            let start = if event.kind == EventKind::TaskPollFinished {
                end.checked_sub(runtime.value_0).unwrap_or(end)
            } else {
                end
            };
            observe(runtime.runtime_id.get(), start, end);
        }
    }
    bounds.retain(|_, window| {
        window.start = window.start.max(window.end.saturating_sub(MAX_WINDOW_NANOS));
        window.end > window.start
    });
    bounds
}

#[must_use]
pub fn runtime_task_id(kind: EventKind, subject_id: u64, related_id: u64) -> Option<u64> {
    match kind {
        EventKind::TaskSpawned
        | EventKind::TaskEnqueued
        | EventKind::TaskMaterialized
        | EventKind::TaskReady
        | EventKind::TaskPollStarted
        | EventKind::TaskPollFinished
        | EventKind::TaskCompleted
        | EventKind::TaskCanceled
        | EventKind::TaskPanicked => (subject_id != 0).then_some(subject_id),
        EventKind::TransferStarted | EventKind::InstanceRelocated | EventKind::TransferFinished => (related_id != 0).then_some(related_id),
        _ => None,
    }
}
