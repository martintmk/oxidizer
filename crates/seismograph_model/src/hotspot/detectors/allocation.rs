// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

use super::super::analyzer::Hotspot;
use super::super::formatting::{format_bytes, format_count};
use super::super::model::*;
use crate::allocations::AllocationSnapshot;
use crate::stack::AllocationStackFilter;

#[derive(Debug)]
/// Detects large or repeated allocations.
pub struct AllocationDetector;

impl Hotspot for AllocationDetector {
    fn name(&self) -> &'static str {
        "allocations"
    }
    fn analyze(&self, model: Model<'_>, config: &Config, findings: &mut Vec<Finding>) {
        if let Some(allocations) = model.allocations {
            allocation_findings(allocations, config, findings);
        }
    }
}

fn allocation_findings(allocations: &AllocationSnapshot, config: &Config, findings: &mut Vec<Finding>) {
    let mut candidates = allocations
        .hotspots
        .iter()
        .filter_map(|hotspot| {
            let location = hotspot.location(AllocationStackFilter::Application);
            let large = hotspot.max_allocation_bytes >= config.large_allocation_bytes;
            let churn = hotspot.allocations >= config.high_allocation_count && hotspot.allocated_bytes >= config.high_allocated_bytes;
            (location != "Backtraces disabled" && (large || churn)).then_some((
                hotspot,
                location,
                large,
                churn,
                hotspot.allocated_bytes.max(hotspot.max_allocation_bytes),
            ))
        })
        .collect::<Vec<_>>();
    candidates.sort_unstable_by_key(|(_, _, _, _, score)| std::cmp::Reverse(*score));
    for (hotspot, location, large, churn, score) in candidates.into_iter().take(config.max_category_findings) {
        let severity = if hotspot.max_allocation_bytes >= config.very_large_allocation_bytes
            || hotspot.allocated_bytes >= config.high_allocated_bytes.saturating_mul(4)
        {
            Severity::High
        } else {
            Severity::Medium
        };
        let title = match (large, churn) {
            (true, true) => "Large repeated allocations",
            (true, false) => "Large allocation",
            (false, true) => "High allocation churn",
            (false, false) => unreachable!("guarded above"),
        };
        let evidence = format!(
            "{} allocations, {} total, {} maximum",
            format_count(hotspot.allocations),
            format_bytes(hotspot.allocated_bytes),
            format_bytes(hotspot.max_allocation_bytes)
        );
        let fix_direction = match (large, churn) {
            (true, true) => "Reuse storage across iterations and stream or chunk the largest temporary values.",
            (true, false) => "Reuse the large buffer when possible, or stream and process the value in bounded chunks.",
            (false, true) => "Reserve predictable capacity and reuse short-lived buffers or collections across iterations.",
            (false, false) => unreachable!("guarded above"),
        };
        findings.push(Finding {
            severity,
            category: Category::Allocation,
            title: title.into(),
            evidence: evidence.clone(),
            location: location.into(),
            explanation: "Repeated or large temporary allocations increase allocator work, memory traffic, and peak working set.".into(),
            agent_instruction: format!(
                "At {location}, reduce this allocation hotspot ({evidence}). {fix_direction} Preserve behavior and defensive checks. Add a \
                 focused test or benchmark, then compare allocation count, total bytes, and maximum allocation with the same workload."
            ),
            score,
        });
    }
}
