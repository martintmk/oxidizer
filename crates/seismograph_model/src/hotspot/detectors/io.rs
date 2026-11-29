// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

use super::super::analyzer::Hotspot;
use super::super::formatting::format_count;
use super::super::model::*;
use crate::io::IoSnapshot;

#[derive(Debug)]
/// Detects retained I/O failures.
pub struct IoDetector;

impl Hotspot for IoDetector {
    fn name(&self) -> &'static str {
        "io"
    }
    fn analyze(&self, model: Model<'_>, config: &Config, findings: &mut Vec<Finding>) {
        io_findings(model.io, config, findings);
    }
}

fn io_findings(io: &IoSnapshot, config: &Config, findings: &mut Vec<Finding>) {
    let mut resources = io.resources.iter().filter(|resource| resource.errors != 0).collect::<Vec<_>>();
    resources.sort_unstable_by_key(|resource| std::cmp::Reverse(resource.errors));
    for resource in resources.into_iter().take(config.max_category_findings) {
        findings.push(Finding {
            severity: Severity::High,
            category: Category::Io,
            title: "I/O failures".into(),
            evidence: format!(
                "{} errors across {} reads and {} writes",
                format_count(resource.errors),
                format_count(resource.reads),
                format_count(resource.writes)
            ),
            location: format!("I/O resource #{}", resource.resource_id),
            explanation: "Failed I/O can trigger retries, partial work, and latency amplification.".into(),
            agent_instruction: format!(
                "Find the instrumentation for I/O resource #{}. Handle the {} retained errors explicitly. Retry only idempotent operations with \
                 bounded policy, preserve the original error, and add success, partial-completion, and failure tests.",
                resource.resource_id, resource.errors
            ),
            score: resource.errors,
        });
    }
}
