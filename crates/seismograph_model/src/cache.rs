// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

#![expect(missing_docs, reason = "event-derived cache records retain stable field names")]

//! Logical cache tiers and outcomes reconstructed from retained events.

use std::collections::BTreeMap;

use seismograph::recorder::event::EventKind;

/// Cache event kinds represented by the logical cache model.
pub const CACHE_EVENT_KINDS: [seismograph::recorder::event::EventKind; 22] = {
    [
        EventKind::CacheHit,
        EventKind::CacheMiss,
        EventKind::CacheExpired,
        EventKind::CacheGetError,
        EventKind::CacheInserted,
        EventKind::CacheInsertRejected,
        EventKind::CacheInsertError,
        EventKind::CacheInvalidated,
        EventKind::CacheInvalidateError,
        EventKind::CacheCleared,
        EventKind::CacheClearError,
        EventKind::CacheRefreshHit,
        EventKind::CacheRefreshMiss,
        EventKind::CacheRefreshError,
        EventKind::CacheEvicted,
        EventKind::CacheComputeSucceeded,
        EventKind::CacheComputeFailed,
        EventKind::CacheComputeReturnedNone,
        EventKind::CachePromotionAccepted,
        EventKind::CachePromotionRejected,
        EventKind::CachePromotionFailed,
        EventKind::CacheRefreshSuppressed,
    ]
};

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct CacheSnapshot {
    pub total_events: u64,
    pub retained_events: u64,
    pub lost_events: u64,
    pub tiers: Vec<CacheTierSummary>,
}

impl CacheSnapshot {
    pub fn from_events(events: &seismograph::recorder::event::Events) -> Self {
        #[derive(Default)]
        struct TierBuilder {
            counts: [u64; CACHE_EVENT_KINDS.len()],
        }

        let mut tiers = BTreeMap::<(u64, bool), TierBuilder>::new();
        let mut retained_events = 0_u64;
        for event in &events.events {
            let Some(index) = CACHE_EVENT_KINDS.iter().position(|kind| *kind == event.kind) else {
                continue;
            };
            let Some(tier_id) = event.object_id().map(seismograph::recorder::event::ObjectId::get) else {
                continue;
            };
            let fallback = event.measurement().is_some_and(|value| value != 0);
            let tier = tiers.entry((tier_id, fallback)).or_default();
            tier.counts[index] = tier.counts[index].saturating_add(1);
            retained_events = retained_events.saturating_add(1);
        }

        let mut tiers = tiers
            .into_iter()
            .map(|((tier_id, fallback), tier)| {
                let count = |kind| {
                    CACHE_EVENT_KINDS
                        .iter()
                        .position(|candidate| *candidate == kind)
                        .map_or(0, |index| tier.counts[index])
                };
                let operations = CACHE_EVENT_KINDS
                    .into_iter()
                    .zip(tier.counts)
                    .filter_map(|(kind, events)| (events != 0).then_some(CacheOperationSummary { kind, events }))
                    .collect::<Vec<_>>();
                CacheTierSummary {
                    tier_id,
                    fallback,
                    events: operations.iter().map(|operation| operation.events).sum(),
                    hits: count(EventKind::CacheHit).saturating_add(count(EventKind::CacheRefreshHit)),
                    misses: count(EventKind::CacheMiss)
                        .saturating_add(count(EventKind::CacheExpired))
                        .saturating_add(count(EventKind::CacheRefreshMiss))
                        .saturating_add(count(EventKind::CacheComputeReturnedNone)),
                    errors: count(EventKind::CacheGetError)
                        .saturating_add(count(EventKind::CacheInsertError))
                        .saturating_add(count(EventKind::CacheInvalidateError))
                        .saturating_add(count(EventKind::CacheClearError))
                        .saturating_add(count(EventKind::CacheRefreshError))
                        .saturating_add(count(EventKind::CacheComputeFailed))
                        .saturating_add(count(EventKind::CachePromotionFailed)),
                    operations,
                }
            })
            .collect::<Vec<_>>();
        tiers.sort_unstable_by_key(|tier| std::cmp::Reverse((tier.events, tier.tier_id, tier.fallback)));

        Self {
            total_events: events.total_events,
            retained_events,
            lost_events: events.lost_events,
            tiers,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CacheTierSummary {
    pub tier_id: u64,
    pub fallback: bool,
    pub events: u64,
    pub hits: u64,
    pub misses: u64,
    pub errors: u64,
    pub operations: Vec<CacheOperationSummary>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CacheOperationSummary {
    pub kind: seismograph::recorder::event::EventKind,
    pub events: u64,
}

#[must_use]
pub const fn cache_event_label(kind: seismograph::recorder::event::EventKind) -> &'static str {
    match kind {
        EventKind::CacheHit => "Hit",
        EventKind::CacheMiss => "Miss",
        EventKind::CacheExpired => "Expired",
        EventKind::CacheGetError => "Get error",
        EventKind::CacheInserted => "Inserted",
        EventKind::CacheInsertRejected => "Insert rejected",
        EventKind::CacheInsertError => "Insert error",
        EventKind::CacheInvalidated => "Invalidated",
        EventKind::CacheInvalidateError => "Invalidate error",
        EventKind::CacheCleared => "Cleared",
        EventKind::CacheClearError => "Clear error",
        EventKind::CacheRefreshHit => "Refresh hit",
        EventKind::CacheRefreshMiss => "Refresh miss",
        EventKind::CacheRefreshError => "Refresh error",
        EventKind::CacheEvicted => "Evicted",
        EventKind::CacheComputeSucceeded => "Compute succeeded",
        EventKind::CacheComputeFailed => "Compute failed",
        EventKind::CacheComputeReturnedNone => "Compute returned none",
        EventKind::CachePromotionAccepted => "Promotion accepted",
        EventKind::CachePromotionRejected => "Promotion rejected",
        EventKind::CachePromotionFailed => "Promotion failed",
        EventKind::CacheRefreshSuppressed => "Refresh suppressed",
        _ => "Unknown",
    }
}
