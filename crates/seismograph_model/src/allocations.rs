// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

#![expect(missing_docs, reason = "event-derived allocation records retain stable field names")]

//! Logical allocation lifetimes and hotspots reconstructed from allocator events.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use seismograph_rallocator::callers::{AddressLookup, Callers};

use crate::stack::{AllocationStackFilter, hotspot_stack};

/// Allocation data required to construct the logical allocation model.
pub trait AllocationSource {
    /// Returns retained allocation callers.
    fn callers(&self) -> Option<&Callers>;

    /// Returns resolved addresses.
    fn addresses(&self) -> &[AddressLookup];
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AllocationSnapshot {
    pub records: Vec<AllocationRecord>,
    pub thread_count: u64,
    pub total_events: u64,
    pub retained_events: u64,
    pub lost_events: u64,
    pub hotspots: Vec<AllocationHotspot>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AllocationRecord {
    operation: &'static str,
    correlation: &'static str,
    actor_id: u64,
    actor_name: Arc<str>,
    sequence: u64,
    lifetime_id: u64,
    origin_log: u64,
    address: u64,
    size: u64,
    alignment: u64,
    heap_key: u64,
    resize: Option<seismograph_rallocator::callers::Resize>,
    application_stack: Arc<[String]>,
    complete_stack: Arc<[String]>,
}

impl AllocationRecord {
    /// Returns the recorded allocation operation.
    #[must_use]
    pub const fn operation(&self) -> &'static str {
        self.operation
    }

    /// Returns the confidence statement for this reconstructed lifetime.
    #[must_use]
    pub const fn correlation(&self) -> &'static str {
        self.correlation
    }

    #[must_use]
    pub fn label(&self) -> String {
        let storage = self.resize.map_or_else(
            || format!("{} B @ 0x{:x}", self.size, self.address),
            |resize| {
                format!(
                    "{} -> {} B @ 0x{:x} -> 0x{:x}",
                    resize.old_size, self.size, resize.old_address, self.address
                )
            },
        );
        format!(
            "{} · {} #{} · {} · view #{} · {}",
            self.operation, self.actor_name, self.actor_id, storage, self.lifetime_id, self.correlation
        )
    }

    #[must_use]
    pub fn details(&self) -> Vec<String> {
        let mut lines = vec![
            format!(
                "Operation: {} · actor recorder thread {} ({}) · sequence {}",
                self.operation, self.actor_id, self.actor_name, self.sequence
            ),
            format!(
                "View-local lifetime #{} · origin recorder log {} · {}",
                self.lifetime_id, self.origin_log, self.correlation
            ),
            format!(
                "Address 0x{:x} · requested {} B · alignment {} B · recorded heap key {}",
                self.address, self.size, self.alignment, self.heap_key
            ),
            "Addresses and source correlation keys may repeat. Pairing uses timestamp, recorder thread, then sequence order, not global lifetime identity."
                .into(),
        ];
        if let Some(resize) = self.resize {
            lines.push(format!(
                "Resize: 0x{:x} / {} B -> 0x{:x} / {} B · {}",
                resize.old_address,
                resize.old_size,
                self.address,
                self.size,
                if resize.old_address == self.address { "in place" } else { "moved" },
            ));
        }
        lines
    }

    #[must_use]
    pub fn stack(&self, filter: AllocationStackFilter) -> &[String] {
        match filter {
            AllocationStackFilter::Application => &self.application_stack,
            AllocationStackFilter::All => &self.complete_stack,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AllocationHotspot {
    pub allocations: u64,
    pub allocated_bytes: u64,
    pub max_allocation_bytes: u64,
    pub live_allocations: u64,
    pub live_bytes: u64,
    pub application_stack: Vec<String>,
    pub complete_stack: Vec<String>,
}

impl AllocationHotspot {
    #[must_use]
    pub fn stack(&self, filter: AllocationStackFilter) -> &[String] {
        match filter {
            AllocationStackFilter::Application => &self.application_stack,
            AllocationStackFilter::All => &self.complete_stack,
        }
    }

    pub fn location(&self, filter: AllocationStackFilter) -> &str {
        self.stack(filter).first().map_or("Backtraces disabled", String::as_str)
    }
}

pub fn deallocated_allocations(source: &(impl AllocationSource + ?Sized)) -> HashSet<(u64, u64)> {
    // Remote frees carry the allocating owner's key but the freeing thread's sequence,
    // so the encoded order does not guarantee that allocations precede deallocations.
    source
        .callers()
        .into_iter()
        .flat_map(|callers| &callers.events)
        .filter(|event| event.kind == seismograph_rallocator::callers::EventKind::Deallocated)
        .map(|event| (event.thread_log_id, event.allocation_id))
        .collect()
}

fn allocation_records(
    events: &[seismograph_rallocator::callers::Event],
    callers: &seismograph_rallocator::callers::Callers,
    deallocated: &HashSet<(u64, u64)>,
    lookups: &HashMap<u64, &seismograph_rallocator::callers::AddressLookup>,
) -> Vec<AllocationRecord> {
    use seismograph_rallocator::callers::EventKind;

    let names = callers
        .thread_names
        .iter()
        .map(|thread| (thread.thread_id, Arc::<str>::from(thread.name.as_str())))
        .collect::<HashMap<_, _>>();
    let unnamed = Arc::<str>::from("unnamed");
    let mut record_stacks = HashMap::<&[u64], (Arc<[String]>, Arc<[String]>)>::new();
    events
        .iter()
        .map(|event| {
            let actor = names.get(&event.event_thread_id).unwrap_or(&unnamed);
            let operation = match event.kind {
                EventKind::Allocated => "alloc",
                EventKind::Reallocated => "resize",
                _ => "free",
            };
            let correlation = if event.kind == EventKind::Deallocated && !event.allocation_recorded {
                "orphan free (no retained allocation)"
            } else if !event.allocation_recorded {
                // Allocations retain their origin, and orphan frees were handled above.
                "orphan resize (no retained allocation)"
            } else if deallocated.contains(&(event.thread_log_id, event.allocation_id)) {
                "matched retained allocation/free pair (source capture)"
            } else {
                "unmatched allocation evidence (NOT proven live)"
            };
            let (application, complete) = record_stacks.entry(&event.call_stack).or_insert_with(|| {
                (
                    hotspot_stack(&event.call_stack, lookups, AllocationStackFilter::Application).into(),
                    hotspot_stack(&event.call_stack, lookups, AllocationStackFilter::All).into(),
                )
            });
            AllocationRecord {
                operation,
                correlation,
                actor_id: event.event_thread_id,
                actor_name: Arc::clone(actor),
                sequence: event.sequence,
                lifetime_id: event.allocation_id,
                origin_log: event.thread_log_id,
                address: event.address,
                size: event.size,
                alignment: event.align,
                heap_key: event.heap_id,
                resize: event.reallocation,
                application_stack: Arc::clone(application),
                complete_stack: Arc::clone(complete),
            }
        })
        .collect()
}

impl AllocationSnapshot {
    /// Builds allocation analysis from a captured allocator source.
    #[must_use]
    pub fn from_source(source: &(impl AllocationSource + ?Sized)) -> Self {
        Self::from_source_with_deallocated(source, &deallocated_allocations(source))
    }

    pub fn from_source_with_deallocated(source: &(impl AllocationSource + ?Sized), deallocated: &HashSet<(u64, u64)>) -> Self {
        Self::from_source_with_events(
            source,
            deallocated,
            source.callers().map_or(&[], |callers| callers.events.as_slice()),
        )
    }

    pub fn from_source_with_events(
        source: &(impl AllocationSource + ?Sized),
        deallocated: &HashSet<(u64, u64)>,
        events: &[seismograph_rallocator::callers::Event],
    ) -> Self {
        use seismograph_rallocator::callers::EventKind;

        #[derive(Default)]
        struct Total {
            allocations: u64,
            allocated_bytes: u64,
            max_allocation_bytes: u64,
            live_allocations: u64,
            live_bytes: u64,
        }

        let Some(callers) = source.callers() else {
            return Self {
                records: Vec::new(),
                thread_count: 0,
                total_events: 0,
                retained_events: 0,
                lost_events: 0,
                hotspots: Vec::new(),
            };
        };
        let mut totals = HashMap::<&[u64], Total>::new();
        for event in events.iter().filter(|event| event.kind == EventKind::Allocated) {
            let total = totals.entry(&event.call_stack).or_default();
            total.allocations = total.allocations.saturating_add(1);
            total.allocated_bytes = total.allocated_bytes.saturating_add(event.size);
            total.max_allocation_bytes = total.max_allocation_bytes.max(event.size);
            if !deallocated.contains(&(event.thread_log_id, event.allocation_id)) {
                total.live_allocations = total.live_allocations.saturating_add(1);
                total.live_bytes = total.live_bytes.saturating_add(event.resized_size.unwrap_or(event.size));
            }
        }
        let lookups = source
            .addresses()
            .iter()
            .map(|lookup| (lookup.address, lookup))
            .collect::<HashMap<_, _>>();
        let records = allocation_records(events, callers, deallocated, &lookups);
        let mut hotspots = totals
            .into_iter()
            .map(|(stack, total)| {
                let application_stack = hotspot_stack(stack, &lookups, AllocationStackFilter::Application);
                let complete_stack = hotspot_stack(stack, &lookups, AllocationStackFilter::All);
                AllocationHotspot {
                    allocations: total.allocations,
                    allocated_bytes: total.allocated_bytes,
                    max_allocation_bytes: total.max_allocation_bytes,
                    live_allocations: total.live_allocations,
                    live_bytes: total.live_bytes,
                    application_stack,
                    complete_stack,
                }
            })
            .collect::<Vec<_>>();
        hotspots.sort_unstable_by(|left, right| {
            right
                .allocations
                .cmp(&left.allocations)
                .then_with(|| right.allocated_bytes.cmp(&left.allocated_bytes))
                .then_with(|| right.live_bytes.cmp(&left.live_bytes))
        });
        Self {
            records,
            thread_count: u64::try_from(callers.threads.len()).unwrap_or(u64::MAX),
            total_events: callers.total_events,
            retained_events: u64::try_from(events.len()).unwrap_or(u64::MAX),
            lost_events: callers.lost_events,
            hotspots,
        }
    }
}
