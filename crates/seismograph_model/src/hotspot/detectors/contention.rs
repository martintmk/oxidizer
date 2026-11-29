// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

use super::super::analyzer::Hotspot;
use super::super::formatting::format_count;
use super::super::model::*;
use crate::primitives::{PrimitiveOperationKind, PrimitiveSnapshot};
use crate::stack::AllocationStackFilter;

#[derive(Debug)]
/// Detects frequent synchronization contention.
pub struct ContentionDetector;

impl Hotspot for ContentionDetector {
    fn name(&self) -> &'static str {
        "contention"
    }
    fn analyze(&self, model: Model<'_>, config: &Config, findings: &mut Vec<Finding>) {
        contention_findings(model.primitives, config, findings);
    }
}

fn contention_findings(primitives: &PrimitiveSnapshot, config: &Config, findings: &mut Vec<Finding>) {
    for group in &primitives.groups {
        for operation in group.operations.iter().filter(|operation| actionable_contention(operation.kind)) {
            if operation.events < config.contention_events {
                continue;
            }
            let Some(hotspot) = operation.hotspots.first() else {
                continue;
            };
            let location = hotspot.location(AllocationStackFilter::Application);
            if location == "Backtraces disabled" {
                continue;
            }
            let severity = if operation.events >= config.contention_events.saturating_mul(10) {
                Severity::High
            } else {
                Severity::Medium
            };
            let evidence = format!(
                "{} retained {} events across {} objects and {} threads; top stack {} events",
                format_count(operation.events),
                operation.kind.label(),
                format_count(operation.objects),
                format_count(operation.threads),
                format_count(hotspot.count)
            );
            findings.push(Finding {
                severity,
                category: Category::Contention,
                title: format!("{} contention", group.kind.label()),
                evidence: evidence.clone(),
                location: location.into(),
                explanation: "Frequent contention can serialize work and increase tail latency. Counts are retained events, not wait duration."
                    .into(),
                agent_instruction: format!(
                    "At {location}, reduce the observed {} ({evidence}). Shorten the critical section, move unrelated work outside the \
                     synchronization boundary, or partition shared state. Preserve synchronization semantics. Add a deterministic concurrency \
                     test and compare retained contention events with the same workload.",
                    operation.kind.label()
                ),
                score: operation.events,
            });
        }
    }
}

const fn actionable_contention(kind: PrimitiveOperationKind) -> bool {
    matches!(
        kind,
        PrimitiveOperationKind::MutexContention
            | PrimitiveOperationKind::RwLockReadContention
            | PrimitiveOperationKind::RwLockWriteContention
            | PrimitiveOperationKind::OnceContention
            | PrimitiveOperationKind::ChannelSendContention
    )
}
