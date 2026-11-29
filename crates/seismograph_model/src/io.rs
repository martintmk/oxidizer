// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

#![expect(missing_docs, reason = "event-derived I/O records retain stable field names")]

//! Logical I/O resources and operations reconstructed from retained events.

use std::collections::BTreeMap;
use std::time::Duration;

use seismograph::recorder::event::EventKind;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct IoSnapshot {
    pub total_events: u64,
    pub retained_events: u64,
    pub lost_events: u64,
    pub resources: Vec<IoResourceSummary>,
}

impl IoSnapshot {
    #[expect(
        clippy::too_many_lines,
        reason = "I/O start and finish events are paired in one ordered pass so partial retained operations remain explicit"
    )]
    #[must_use]
    pub fn from_events(events: &seismograph::recorder::event::Events) -> Self {
        use seismograph::recorder::io::IoOutcome;

        #[derive(Default)]
        struct ResourceBuilder {
            kind: Option<seismograph::recorder::io::IoResourceKind>,
            events: u64,
            reads: u64,
            writes: u64,
            completed: u64,
            errors: u64,
            canceled: u64,
            requested_bytes: u64,
            completed_bytes: u64,
        }

        #[derive(Default)]
        struct OperationBuilder {
            resource_id: u64,
            resource_kind: Option<seismograph::recorder::io::IoResourceKind>,
            kind: Option<IoOperationKind>,
            thread_id: u64,
            buffer_id: Option<u64>,
            requested_bytes: u64,
            completed_bytes: u64,
            buffer_len: u64,
            buffer_span_count: u32,
            outcome: Option<IoOutcome>,
            started_at: Option<u64>,
            finished_at: Option<u64>,
        }

        let mut resources = BTreeMap::<u64, ResourceBuilder>::new();
        let mut operations = BTreeMap::<u64, OperationBuilder>::new();
        let mut retained_events = 0_u64;
        for event in &events.events {
            let Some(io) = event.io() else {
                continue;
            };
            retained_events = retained_events.saturating_add(1);
            let resource_id = io.resource_id.get();
            let resource = resources.entry(resource_id).or_default();
            resource.kind = Some(io.resource_kind);
            resource.events = resource.events.saturating_add(1);

            let operation = operations.entry(io.operation_id.get()).or_default();
            operation.resource_id = resource_id;
            operation.resource_kind = Some(io.resource_kind);
            operation.thread_id = event.thread_id.get();
            operation.buffer_id = io.buffer_id.map(seismograph::recorder::io::BufferId::get);
            operation.requested_bytes = io.requested_bytes;
            operation.completed_bytes = io.completed_bytes;
            operation.buffer_len = io.buffer_len;
            operation.buffer_span_count = io.buffer_span_count;
            operation.outcome = Some(io.outcome);

            match event.kind {
                EventKind::IoReadStarted => {
                    resource.reads = resource.reads.saturating_add(1);
                    resource.requested_bytes = resource.requested_bytes.saturating_add(io.requested_bytes);
                    operation.kind = Some(IoOperationKind::Read);
                    operation.started_at = Some(event.timestamp.ticks());
                }
                EventKind::IoWriteStarted => {
                    resource.writes = resource.writes.saturating_add(1);
                    resource.requested_bytes = resource.requested_bytes.saturating_add(io.requested_bytes);
                    operation.kind = Some(IoOperationKind::Write);
                    operation.started_at = Some(event.timestamp.ticks());
                }
                EventKind::IoReadFinished | EventKind::IoWriteFinished => {
                    operation.kind = Some(if event.kind == EventKind::IoReadFinished {
                        IoOperationKind::Read
                    } else {
                        IoOperationKind::Write
                    });
                    operation.finished_at = Some(event.timestamp.ticks());
                    resource.completed = resource.completed.saturating_add(1);
                    resource.completed_bytes = resource.completed_bytes.saturating_add(io.completed_bytes);
                    resource.errors = resource.errors.saturating_add(u64::from(io.outcome == IoOutcome::Error));
                    resource.canceled = resource.canceled.saturating_add(u64::from(io.outcome == IoOutcome::Canceled));
                }
                _ => {}
            }
        }

        let mut operations_by_resource = BTreeMap::<u64, Vec<IoOperationSummary>>::new();
        for (operation_id, operation) in operations {
            let Some(kind) = operation.kind else {
                continue;
            };
            let (Some(resource_kind), Some(outcome)) = (operation.resource_kind, operation.outcome) else {
                continue;
            };
            operations_by_resource
                .entry(operation.resource_id)
                .or_default()
                .push(IoOperationSummary {
                    operation_id,
                    kind,
                    thread_id: operation.thread_id,
                    buffer_id: operation.buffer_id,
                    requested_bytes: operation.requested_bytes,
                    completed_bytes: operation.completed_bytes,
                    buffer_len: operation.buffer_len,
                    buffer_span_count: operation.buffer_span_count,
                    resource_kind,
                    outcome,
                    duration: operation
                        .started_at
                        .zip(operation.finished_at)
                        .map(|(started, finished)| Duration::from_nanos(finished.saturating_sub(started))),
                    timestamp: operation.finished_at.or(operation.started_at).unwrap_or_default(),
                });
        }
        for operations in operations_by_resource.values_mut() {
            operations.sort_unstable_by_key(|operation| std::cmp::Reverse((operation.timestamp, operation.operation_id)));
        }

        let mut resources = resources
            .into_iter()
            .filter_map(|(resource_id, resource)| {
                Some(IoResourceSummary {
                    resource_id,
                    kind: resource.kind?,
                    events: resource.events,
                    reads: resource.reads,
                    writes: resource.writes,
                    completed: resource.completed,
                    errors: resource.errors,
                    canceled: resource.canceled,
                    requested_bytes: resource.requested_bytes,
                    completed_bytes: resource.completed_bytes,
                    operations: operations_by_resource.remove(&resource_id).unwrap_or_default(),
                })
            })
            .collect::<Vec<_>>();
        resources.sort_unstable_by_key(|resource| std::cmp::Reverse((resource.completed_bytes, resource.events, resource.resource_id)));

        Self {
            total_events: events.total_events,
            retained_events,
            lost_events: events.lost_events,
            resources,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IoResourceSummary {
    pub resource_id: u64,
    pub kind: seismograph::recorder::io::IoResourceKind,
    pub events: u64,
    pub reads: u64,
    pub writes: u64,
    pub completed: u64,
    pub errors: u64,
    pub canceled: u64,
    pub requested_bytes: u64,
    pub completed_bytes: u64,
    pub operations: Vec<IoOperationSummary>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IoOperationSummary {
    pub operation_id: u64,
    pub kind: IoOperationKind,
    pub thread_id: u64,
    pub buffer_id: Option<u64>,
    pub requested_bytes: u64,
    pub completed_bytes: u64,
    pub buffer_len: u64,
    pub buffer_span_count: u32,
    pub resource_kind: seismograph::recorder::io::IoResourceKind,
    pub outcome: seismograph::recorder::io::IoOutcome,
    pub duration: Option<Duration>,
    timestamp: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IoOperationKind {
    Read,
    Write,
}

impl IoOperationKind {
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Read => "Read",
            Self::Write => "Write",
        }
    }
}
