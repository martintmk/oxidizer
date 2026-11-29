// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

use super::super::analyzer::Hotspot;
use super::super::formatting::format_count;
use super::super::model::*;
use crate::cache::CacheSnapshot;

#[derive(Debug)]
/// Detects cache errors and low hit rates.
pub struct CacheDetector;

impl Hotspot for CacheDetector {
    fn name(&self) -> &'static str {
        "cache"
    }
    fn analyze(&self, model: Model<'_>, config: &Config, findings: &mut Vec<Finding>) {
        cache_findings(model.cache, config, findings);
    }
}

fn cache_findings(cache: &CacheSnapshot, config: &Config, findings: &mut Vec<Finding>) {
    let mut tiers = cache
        .tiers
        .iter()
        .filter(|tier| {
            let lookups = tier.hits.saturating_add(tier.misses).saturating_add(tier.errors);
            tier.errors != 0
                || (lookups >= config.cache_lookups && tier.misses.saturating_mul(100) >= lookups.saturating_mul(config.cache_miss_percent))
        })
        .collect::<Vec<_>>();
    tiers.sort_unstable_by_key(|tier| std::cmp::Reverse((tier.errors, tier.misses)));
    for tier in tiers.into_iter().take(config.max_category_findings) {
        let lookups = tier.hits.saturating_add(tier.misses).saturating_add(tier.errors);
        if tier.errors != 0 {
            findings.push(Finding {
                severity: Severity::High,
                category: Category::Cache,
                title: "Cache operation errors".into(),
                evidence: format!(
                    "{} errors across {} lookup outcomes",
                    format_count(tier.errors),
                    format_count(lookups)
                ),
                location: format!("cache tier 0x{:x}", tier.tier_id),
                explanation: "Cache errors can turn an optimization into request failures or repeated fallback work.".into(),
                agent_instruction: format!(
                    "Find the cache instrumentation for tier 0x{:x}. Fix the {} retained cache errors without hiding them or converting them to \
                     hits. Preserve fallback behavior. Add deterministic error and recovery tests, then compare the error count.",
                    tier.tier_id, tier.errors
                ),
                score: tier.errors,
            });
        }
        if lookups < config.cache_lookups || tier.misses.saturating_mul(100) < lookups.saturating_mul(config.cache_miss_percent) {
            continue;
        }
        let miss_percent = u128::from(tier.misses).saturating_mul(100) / u128::from(lookups);
        findings.push(Finding {
            severity: Severity::Medium,
            category: Category::Cache,
            title: "Low cache hit rate".into(),
            evidence: format!(
                "{} hits, {} misses, {} errors ({}% misses)",
                format_count(tier.hits),
                format_count(tier.misses),
                format_count(tier.errors),
                miss_percent
            ),
            location: format!("cache tier 0x{:x}", tier.tier_id),
            explanation: "A low hit rate adds compute, allocation, or I/O work while retaining cache maintenance overhead.".into(),
            agent_instruction: format!(
                "Find the cache instrumentation for tier 0x{:x}. Improve the observed hit rate by checking key normalization, capacity, lifetime, \
                 and invalidation behavior. Do not extend lifetime beyond correctness requirements. Add deterministic hit, miss, and eviction tests, \
                 then compare the same workload.",
                tier.tier_id
            ),
            score: tier.misses,
        });
    }
}
