// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, OnceLock};
use std::time::{Instant, SystemTime};

#[cfg(test)]
use seismograph_model::operation::ThreadOperationKind;
#[cfg(test)]
use seismograph_model::runtime::RuntimeSnapshot as RuntimeMonitorSnapshot;
#[cfg(test)]
use seismograph_model::runtime::{BlockingTaskGroupSummary, runtime_task_id};

pub(super) struct CapturedSnapshot {
    pub(super) model: seismograph_model::Snapshot,
    pub(super) native: Option<Arc<seismograph_rallocator::native::Snapshot>>,
    pub(super) mimalloc: Option<Arc<seismograph_rallocator::snapshot::Snapshot>>,
    pub(super) memory: Option<MemorySnapshot>,
    pub(super) heap_error: Option<String>,
    pub(super) hotspots: OnceLock<seismograph_model::hotspot::Report>,
    pub(super) captured_at: Option<SystemTime>,
    pub(super) captured_instant: Option<Instant>,
    pub(super) filter_index: Option<Arc<super::filter_index::FilterIndex>>,
    pub(super) filter_summary: super::filter_index::FilterSummary,
}

impl CapturedSnapshot {
    pub(super) fn hotspots(&self) -> &seismograph_model::hotspot::Report {
        self.hotspots
            .get_or_init(|| seismograph_model::hotspot::Analyzer::default().analyze(&self.model))
    }
}

pub(super) struct RuntimeSnapshot {
    pub(super) model: seismograph_model::Snapshot,
}

impl RuntimeSnapshot {
    #[cfg(test)]
    pub(super) fn from_events(
        decoded: &seismograph::snapshot::DecodedSnapshot,
        addresses: &[seismograph_rallocator::callers::AddressLookup],
        runtime_source: Option<&seismograph_runtime::snapshot::Snapshot>,
    ) -> Self {
        let identities = seismograph_model::allocation_identities::for_capture(&decoded.events);
        Self::from_events_with_progress(decoded, addresses, runtime_source, identities.as_ref(), &mut |_| {})
    }

    pub(super) fn from_events_with_progress(
        decoded: &seismograph::snapshot::DecodedSnapshot,
        addresses: &[seismograph_rallocator::callers::AddressLookup],
        runtime_source: Option<&seismograph_runtime::snapshot::Snapshot>,
        identities: Option<&seismograph_model::allocation_identities::Identities>,
        progress: &mut impl FnMut(super::snapshot::Phase),
    ) -> Self {
        let task_events = seismograph_model::task_events::TaskEventsSnapshot::from_events_with_identities(
            &decoded.events,
            addresses,
            runtime_source,
            identities,
        );
        Self::from_events_with_attribution(decoded, addresses, runtime_source, task_events, identities, progress)
    }

    pub(super) fn from_events_with_attribution(
        decoded: &seismograph::snapshot::DecodedSnapshot,
        addresses: &[seismograph_rallocator::callers::AddressLookup],
        runtime_source: Option<&seismograph_runtime::snapshot::Snapshot>,
        task_events: seismograph_model::task_events::TaskEventsSnapshot,
        identities: Option<&seismograph_model::allocation_identities::Identities>,
        progress: &mut impl FnMut(super::snapshot::Phase),
    ) -> Self {
        use super::snapshot::Phase;
        let model =
            seismograph_model::Snapshot::from_events_with_task_events(&decoded.events, runtime_source, addresses, task_events, identities);
        progress(Phase::Primitives);
        progress(Phase::Runtime);
        progress(Phase::Io);
        progress(Phase::Cache);
        progress(Phase::Threads);
        Self { model }
    }
}

#[cfg(test)]
use seismograph_model::allocations::deallocated_allocations;
use seismograph_model::allocations::{AllocationHotspot, AllocationSnapshot};
#[cfg(test)]
use seismograph_model::cache::{CACHE_EVENT_KINDS, CacheSnapshot, cache_event_label};
#[cfg(test)]
use seismograph_model::io::{IoOperationKind, IoSnapshot};
use seismograph_model::primitives::{PrimitiveGroup, PrimitiveOperation};
#[cfg(test)]
use seismograph_model::primitives::{PrimitiveHotspot, PrimitiveKind, PrimitiveOperationKind, PrimitiveSnapshot};
#[cfg(test)]
use seismograph_model::stack::primitive_stack;
use seismograph_model::stack::{AllocationStackFilter, hotspot_stack};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum PrimitiveSort {
    Events,
    Objects,
    Threads,
    Hotspots,
}

impl PrimitiveSort {
    pub(super) const fn next(self) -> Self {
        match self {
            Self::Events => Self::Objects,
            Self::Objects => Self::Threads,
            Self::Threads => Self::Hotspots,
            Self::Hotspots => Self::Events,
        }
    }

    pub(super) const fn previous(self) -> Self {
        match self {
            Self::Events => Self::Hotspots,
            Self::Objects => Self::Events,
            Self::Threads => Self::Objects,
            Self::Hotspots => Self::Threads,
        }
    }
}

pub(super) fn sorted_primitive_operations(group: &PrimitiveGroup, sort: PrimitiveSort, descending: bool) -> Vec<&PrimitiveOperation> {
    let mut operations = group
        .operations
        .iter()
        .filter(|operation| operation.events != 0)
        .collect::<Vec<_>>();
    operations.sort_unstable_by(|left, right| {
        let contention = right.kind.is_contention().cmp(&left.kind.is_contention());
        let ordering = match sort {
            PrimitiveSort::Events => left.events.cmp(&right.events),
            PrimitiveSort::Objects => left.objects.cmp(&right.objects),
            PrimitiveSort::Threads => left.threads.cmp(&right.threads),
            PrimitiveSort::Hotspots => left.hotspots.len().cmp(&right.hotspots.len()),
        }
        .then_with(|| left.events.cmp(&right.events));
        contention.then(if descending { ordering.reverse() } else { ordering })
    });
    operations
}

#[cfg(test)]
use seismograph_model::thread_summary::{ThreadObject, ThreadSnapshot, ThreadStack};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum AllocationSort {
    Allocations,
    AllocatedBytes,
    AverageBytes,
    MaximumBytes,
    LiveAllocations,
    LiveBytes,
}

impl AllocationSort {
    pub(super) const fn next(self) -> Self {
        match self {
            Self::Allocations => Self::AllocatedBytes,
            Self::AllocatedBytes => Self::AverageBytes,
            Self::AverageBytes => Self::MaximumBytes,
            Self::MaximumBytes => Self::LiveAllocations,
            Self::LiveAllocations => Self::LiveBytes,
            Self::LiveBytes => Self::Allocations,
        }
    }

    pub(super) const fn previous(self) -> Self {
        match self {
            Self::Allocations => Self::LiveBytes,
            Self::AllocatedBytes => Self::Allocations,
            Self::AverageBytes => Self::AllocatedBytes,
            Self::MaximumBytes => Self::AverageBytes,
            Self::LiveAllocations => Self::MaximumBytes,
            Self::LiveBytes => Self::LiveAllocations,
        }
    }
}

pub(super) fn sorted_allocation_hotspots(
    allocations: &AllocationSnapshot,
    sort: AllocationSort,
    descending: bool,
) -> Vec<&AllocationHotspot> {
    let mut hotspots = allocations.hotspots.iter().collect::<Vec<_>>();
    hotspots.sort_unstable_by(|left, right| {
        let ordering = match sort {
            AllocationSort::Allocations => left.allocations.cmp(&right.allocations),
            AllocationSort::AllocatedBytes => left.allocated_bytes.cmp(&right.allocated_bytes),
            AllocationSort::AverageBytes => average_bytes(left).cmp(&average_bytes(right)),
            AllocationSort::MaximumBytes => left.max_allocation_bytes.cmp(&right.max_allocation_bytes),
            AllocationSort::LiveAllocations => left.live_allocations.cmp(&right.live_allocations),
            AllocationSort::LiveBytes => left.live_bytes.cmp(&right.live_bytes),
        }
        .then_with(|| left.allocated_bytes.cmp(&right.allocated_bytes))
        .then_with(|| left.allocations.cmp(&right.allocations));
        if descending { ordering.reverse() } else { ordering }
    });
    hotspots
}

fn average_bytes(hotspot: &AllocationHotspot) -> u64 {
    hotspot.allocated_bytes.checked_div(hotspot.allocations).unwrap_or_default()
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct MemorySnapshot {
    pub(super) live_bytes: u64,
    pub(super) peak_live_bytes: u64,
    pub(super) peak_live_bytes_scope: crate::allocator_view::PeakLiveBytesScope,
    pub(super) mapped_bytes: u64,
    pub(super) allocations: u64,
    pub(super) reserved_bytes: u64,
    pub(super) used_slices: u64,
    pub(super) free_slices: u64,
    pub(super) slice_bytes: u64,
    pub(super) small_slices: u64,
    pub(super) medium_slices: u64,
    pub(super) bump_slices: u64,
    pub(super) unknown_slices: u64,
    pub(super) regions: Vec<MemoryRegion>,
    pub(super) size_classes: Vec<MemorySizeClass>,
    pub(super) medium_allocations: MediumAllocations,
    pub(super) tiers: Vec<MemoryTierData>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct MemoryRegion {
    pub(super) index: u32,
    pub(super) reserved_bytes: u64,
    pub(super) used_slices: u64,
    pub(super) free_slices: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct MemorySizeClass {
    pub(super) block_bytes: u64,
    pub(super) live_allocations: u64,
    pub(super) capacity_blocks: u64,
    pub(super) requested_bytes: u64,
    pub(super) usable_bytes: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct MediumAllocations {
    pub(super) count: u64,
    pub(super) requested_bytes: u64,
    pub(super) usable_bytes: u64,
    pub(super) span_slices: u64,
    pub(super) largest_requested_bytes: u64,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) enum MemoryTier {
    Small,
    Medium,
    Direct,
}

impl MemoryTier {
    const ALL: [Self; 3] = [Self::Small, Self::Medium, Self::Direct];

    pub(super) const fn next(self) -> Self {
        match self {
            Self::Small => Self::Medium,
            Self::Medium => Self::Direct,
            Self::Direct => Self::Small,
        }
    }

    pub(super) const fn previous(self) -> Self {
        match self {
            Self::Small => Self::Direct,
            Self::Medium => Self::Small,
            Self::Direct => Self::Medium,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct MemoryTierData {
    pub(super) kind: MemoryTier,
    pub(super) current_allocations: u64,
    pub(super) current_bytes: u64,
    pub(super) buckets: Vec<MemoryBucket>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct MemoryBucket {
    pub(super) lower_bytes: u64,
    pub(super) upper_bytes: u64,
    pub(super) allocations: u64,
    pub(super) allocated_bytes: u64,
    pub(super) live_allocations: u64,
    pub(super) live_bytes: u64,
    pub(super) topology_live_allocations: Option<u64>,
    pub(super) capacity_blocks: Option<u64>,
    pub(super) requested_bytes: Option<u64>,
    pub(super) usable_bytes: Option<u64>,
    pub(super) hotspots: Vec<AllocationHotspot>,
}

#[derive(Default)]
struct MemoryHotspotTotal {
    allocations: u64,
    allocated_bytes: u64,
    max_allocation_bytes: u64,
    live_allocations: u64,
    live_bytes: u64,
}

#[derive(Default)]
struct MemoryBucketTotal<'a> {
    allocations: u64,
    allocated_bytes: u64,
    live_allocations: u64,
    live_bytes: u64,
    hotspots: HashMap<&'a [u64], MemoryHotspotTotal>,
}

impl MemorySnapshot {
    #[cfg(test)]
    pub(super) fn from_snapshot(snapshot: &crate::allocator_view::Snapshot) -> Self {
        Self::from_snapshot_with_deallocated(snapshot, &deallocated_allocations(snapshot))
    }

    pub(super) fn from_snapshot_with_deallocated(snapshot: &crate::allocator_view::Snapshot, deallocated: &HashSet<(u64, u64)>) -> Self {
        Self::from_snapshot_with_events(
            snapshot,
            deallocated,
            snapshot.callers.as_ref().map_or(&[], |callers| callers.events.as_slice()),
        )
    }

    pub(super) fn from_snapshot_with_events(
        snapshot: &crate::allocator_view::Snapshot,
        deallocated: &HashSet<(u64, u64)>,
        events: &[seismograph_rallocator::callers::Event],
    ) -> Self {
        let mut small_slices = 0;
        let mut medium_slices = 0;
        let mut bump_slices = 0;
        let mut unknown_slices = 0;
        let mut medium_allocations = MediumAllocations::default();
        for slice in snapshot.topology.iter().flat_map(|region| &region.slices) {
            match slice.kind {
                crate::allocator_topology::SliceKind::Small => small_slices += 1,
                crate::allocator_topology::SliceKind::Medium => {
                    medium_slices += 1;
                    medium_allocations.count += 1;
                    medium_allocations.requested_bytes = medium_allocations.requested_bytes.saturating_add(slice.requested_bytes);
                    medium_allocations.usable_bytes = medium_allocations.usable_bytes.saturating_add(slice.usable_bytes);
                    medium_allocations.span_slices = medium_allocations.span_slices.saturating_add(u64::from(slice.span_slices));
                    medium_allocations.largest_requested_bytes = medium_allocations.largest_requested_bytes.max(slice.requested_bytes);
                }
                crate::allocator_topology::SliceKind::Bump => bump_slices += 1,
                crate::allocator_topology::SliceKind::Unknown => unknown_slices += 1,
            }
        }
        let mut size_classes = snapshot
            .size_classes
            .iter()
            .map(|class| {
                let capacity_blocks = snapshot
                    .topology
                    .iter()
                    .flat_map(|region| &region.slices)
                    .flat_map(|slice| &slice.segments)
                    .filter(|segment| u64::from(segment.class_index) == u64::from(class.class_index))
                    .map(|segment| u64::from(segment.usable_blocks))
                    .sum();
                MemorySizeClass {
                    block_bytes: class.block_bytes,
                    live_allocations: class.live_allocations.value,
                    capacity_blocks,
                    requested_bytes: class.requested_bytes.value,
                    usable_bytes: class.usable_bytes.value,
                }
            })
            .collect::<Vec<_>>();
        size_classes.sort_unstable_by_key(|class| class.block_bytes);
        let tiers = memory_tiers(snapshot, &size_classes, &medium_allocations, deallocated, events);
        Self {
            live_bytes: snapshot.stats.live_bytes,
            peak_live_bytes: snapshot.stats.peak_live_bytes,
            peak_live_bytes_scope: snapshot.stats.peak_live_bytes_scope,
            mapped_bytes: snapshot.stats.mapped_bytes,
            allocations: snapshot.stats.allocations,
            reserved_bytes: snapshot.regions.iter().map(|region| region.reserved_bytes).sum(),
            used_slices: snapshot.regions.iter().map(|region| region.used_slices).sum(),
            free_slices: snapshot.regions.iter().map(|region| region.free_slices).sum(),
            slice_bytes: snapshot.topology.first().map_or(0, |region| region.slice_bytes),
            small_slices,
            medium_slices,
            bump_slices,
            unknown_slices,
            regions: snapshot
                .regions
                .iter()
                .map(|region| MemoryRegion {
                    index: region.index,
                    reserved_bytes: region.reserved_bytes,
                    used_slices: region.used_slices,
                    free_slices: region.free_slices,
                })
                .collect(),
            size_classes,
            medium_allocations,
            tiers,
        }
    }
}

fn memory_tiers(
    snapshot: &crate::allocator_view::Snapshot,
    size_classes: &[MemorySizeClass],
    medium_allocations: &MediumAllocations,
    deallocated: &HashSet<(u64, u64)>,
    events: &[seismograph_rallocator::callers::Event],
) -> Vec<MemoryTierData> {
    let lookups = snapshot
        .addresses
        .iter()
        .map(|lookup| (lookup.address, lookup))
        .collect::<HashMap<_, _>>();
    let mut totals = retained_memory_totals(snapshot, size_classes, deallocated, events);
    let small_current_allocations = size_classes.iter().map(|class| class.live_allocations).sum();
    let small_current_bytes = size_classes.iter().map(|class| class.requested_bytes).sum();
    MemoryTier::ALL
        .into_iter()
        .map(|kind| {
            let mut tier_totals = totals.remove(&kind).unwrap_or_default();
            let buckets: Vec<MemoryBucket> = match kind {
                MemoryTier::Small => {
                    let mut lower = 1;
                    size_classes
                        .iter()
                        .map(|class| {
                            let bucket = memory_bucket(
                                lower,
                                class.block_bytes,
                                tier_totals.remove(&class.block_bytes).unwrap_or_default(),
                                &lookups,
                            );
                            lower = class.block_bytes.saturating_add(1);
                            MemoryBucket {
                                topology_live_allocations: Some(class.live_allocations),
                                capacity_blocks: Some(class.capacity_blocks),
                                requested_bytes: Some(class.requested_bytes),
                                usable_bytes: Some(class.usable_bytes),
                                ..bucket
                            }
                        })
                        .collect()
                }
                MemoryTier::Medium | MemoryTier::Direct => tier_totals
                    .into_iter()
                    .map(|(bucket, total)| {
                        let (lower, upper) = histogram_bounds(bucket);
                        memory_bucket(lower, upper, total, &lookups)
                    })
                    .collect(),
            };
            let (current_allocations, current_bytes) = match kind {
                MemoryTier::Small => (small_current_allocations, small_current_bytes),
                MemoryTier::Medium => (medium_allocations.count, medium_allocations.requested_bytes),
                MemoryTier::Direct => {
                    let current_allocations = buckets.iter().map(|bucket| bucket.live_allocations).sum();
                    let current_bytes = buckets.iter().map(|bucket| bucket.live_bytes).sum();
                    (current_allocations, current_bytes)
                }
            };
            MemoryTierData {
                kind,
                current_allocations,
                current_bytes,
                buckets,
            }
        })
        .collect()
}

fn retained_memory_totals<'a>(
    snapshot: &crate::allocator_view::Snapshot,
    size_classes: &[MemorySizeClass],
    deallocated: &HashSet<(u64, u64)>,
    events: &'a [seismograph_rallocator::callers::Event],
) -> BTreeMap<MemoryTier, BTreeMap<u64, MemoryBucketTotal<'a>>> {
    use seismograph_rallocator::callers::EventKind;

    const MAX_SMALL_ALIGNMENT_BYTES: u64 = 4 * 1024;

    let maximum_small = size_classes.last().map_or(0, |class| class.block_bytes);
    let medium_slice = snapshot.topology.first().map_or(64 * 1024, |region| region.slice_bytes);
    let medium_region = snapshot.topology.first().map_or(1024 * 1024 * 1024, |region| region.region_bytes);
    let classify = |size: u64, align: u64| {
        let tier = allocation_tier(size, align, maximum_small, MAX_SMALL_ALIGNMENT_BYTES, medium_slice, medium_region);
        let bucket = match tier {
            MemoryTier::Small => {
                // Backend small classes exceed both one and two bytes.
                // #[gamma::skip(literal.int_decrement, literal.int_increment)]
                let required = size.max(align).max(1);
                size_classes
                    .iter()
                    .find(|class| class.block_bytes >= required)
                    .map_or(maximum_small, |class| class.block_bytes)
            }
            MemoryTier::Medium | MemoryTier::Direct => u64::from(histogram_bucket(size)),
        };
        (tier, bucket)
    };
    let mut totals = BTreeMap::<MemoryTier, BTreeMap<u64, MemoryBucketTotal>>::new();
    for event in events.iter().filter(|event| event.kind == EventKind::Allocated) {
        let (tier, bucket) = classify(event.size, event.align);
        let total = totals.entry(tier).or_default().entry(bucket).or_default();
        total.allocations = total.allocations.saturating_add(1);
        total.allocated_bytes = total.allocated_bytes.saturating_add(event.size);
        let hotspot = total.hotspots.entry(&event.call_stack).or_default();
        hotspot.allocations = hotspot.allocations.saturating_add(1);
        hotspot.allocated_bytes = hotspot.allocated_bytes.saturating_add(event.size);
        hotspot.max_allocation_bytes = hotspot.max_allocation_bytes.max(event.size);
        if !deallocated.contains(&(event.thread_log_id, event.allocation_id)) {
            let size = event.resized_size.unwrap_or(event.size);
            let (tier, bucket) = classify(size, event.align);
            let total = totals.entry(tier).or_default().entry(bucket).or_default();
            total.live_allocations = total.live_allocations.saturating_add(1);
            total.live_bytes = total.live_bytes.saturating_add(size);
            let hotspot = total.hotspots.entry(&event.call_stack).or_default();
            hotspot.live_allocations = hotspot.live_allocations.saturating_add(1);
            hotspot.live_bytes = hotspot.live_bytes.saturating_add(size);
        }
    }
    totals
}

fn allocation_tier(
    size: u64,
    align: u64,
    maximum_small: u64,
    maximum_small_alignment: u64,
    medium_slice: u64,
    medium_region: u64,
) -> MemoryTier {
    let required_small = size.max(align).max(1);
    if align <= maximum_small_alignment && required_small <= maximum_small {
        MemoryTier::Small
    } else {
        let medium_slices = size.max(1).saturating_add(medium_slice.saturating_sub(1)) / medium_slice.max(1);
        if align <= medium_slice && medium_slices.saturating_mul(medium_slice) <= medium_region {
            MemoryTier::Medium
        } else {
            MemoryTier::Direct
        }
    }
}

fn histogram_bucket(size: u64) -> u32 {
    if size == 0 { 0 } else { u64::BITS - size.leading_zeros() }
}

fn histogram_bounds(bucket: u64) -> (u64, u64) {
    if bucket == 0 {
        return (0, 0);
    }
    let shift = u32::try_from(bucket.saturating_sub(1)).unwrap_or(u32::MAX).min(63);
    let lower = 1_u64 << shift;
    let upper = if shift == 63 {
        u64::MAX
    } else {
        (1_u64 << (shift + 1)).saturating_sub(1)
    };
    (lower, upper)
}

fn memory_bucket(
    lower_bytes: u64,
    upper_bytes: u64,
    total: MemoryBucketTotal<'_>,
    lookups: &HashMap<u64, &seismograph_rallocator::callers::AddressLookup>,
) -> MemoryBucket {
    let mut hotspots = total
        .hotspots
        .into_iter()
        .map(|(stack, total)| AllocationHotspot {
            allocations: total.allocations,
            allocated_bytes: total.allocated_bytes,
            max_allocation_bytes: total.max_allocation_bytes,
            live_allocations: total.live_allocations,
            live_bytes: total.live_bytes,
            application_stack: hotspot_stack(stack, lookups, AllocationStackFilter::Application),
            complete_stack: hotspot_stack(stack, lookups, AllocationStackFilter::All),
        })
        .collect::<Vec<_>>();
    hotspots.sort_unstable_by(|left, right| {
        right
            .allocations
            .cmp(&left.allocations)
            .then_with(|| right.allocated_bytes.cmp(&left.allocated_bytes))
    });
    MemoryBucket {
        lower_bytes,
        upper_bytes,
        allocations: total.allocations,
        allocated_bytes: total.allocated_bytes,
        live_allocations: total.live_allocations,
        live_bytes: total.live_bytes,
        topology_live_allocations: None,
        capacity_blocks: None,
        requested_bytes: None,
        usable_bytes: None,
        hotspots,
    }
}

#[cfg(test)]
mod tests {
    use seismograph::recorder::Policies;
    use seismograph::recorder::event::{
        Address as RuntimeAddress, Event as RuntimeEvent, EventClock, EventKind as RuntimeEventKind, EventPayload, EventSequence,
        EventTimestamp, Events, NumericEvent, ObjectId,
    };
    use seismograph::recorder::io::{IoEvent, IoOperationId, IoOutcome, IoResourceId, IoResourceKind};
    use seismograph::recorder::runtime::{RuntimeEvent as RuntimeEventPayload, RuntimeId, TypeDescriptorId, WorkerId};
    use seismograph::recorder::thread::{ThreadId, ThreadLog};
    use seismograph_model::runtime::{DurationSummary, TaskOutcomeSummary};
    use seismograph_model::timeline::{ExecutionMetrics, Interval, median};
    use seismograph_rallocator::callers::{
        AddressLookup, AddressLookupFields, Callers, CallersFields, Event, EventFields, EventKind, HeapKind,
    };

    use super::*;

    fn d(nanos: u64) -> std::time::Duration {
        std::time::Duration::from_nanos(nanos)
    }

    fn ds<const N: usize>(nanos: [u64; N]) -> [std::time::Duration; N] {
        nanos.map(d)
    }

    fn is_internal_primitive_frame(lookup: Option<&AddressLookup>) -> bool {
        let Some(lookup) = lookup else {
            return false;
        };
        let lookups = HashMap::from([(lookup.address, lookup)]);
        primitive_stack(&[lookup.address], &lookups, AllocationStackFilter::Application) == ["No application frames after filtering"]
    }

    fn is_internal_allocation_frame(lookup: Option<&AddressLookup>) -> bool {
        let Some(lookup) = lookup else {
            return false;
        };
        let lookups = HashMap::from([(lookup.address, lookup)]);
        hotspot_stack(&[lookup.address], &lookups, AllocationStackFilter::Application) == ["No application frames after filtering"]
    }

    fn format_hotspot_frame(address: u64, lookup: Option<&AddressLookup>) -> String {
        let lookups = lookup.into_iter().map(|lookup| (lookup.address, lookup)).collect::<HashMap<_, _>>();
        hotspot_stack(&[address], &lookups, AllocationStackFilter::All)
            .into_iter()
            .next()
            .unwrap()
    }

    #[test]
    fn resized_retained_bytes_move_tiers_without_adding_allocation_traffic() {
        let mut snapshot = crate::allocator_view::Snapshot::new();
        snapshot.size_classes.push(crate::allocator_view::SizeClass {
            class_index: 0,
            block_bytes: 64,
            live_allocations: crate::allocator_view::Estimate::default(),
            requested_bytes: crate::allocator_view::Estimate::default(),
            usable_bytes: crate::allocator_view::Estimate::default(),
        });
        let mut allocation = Event::from_fields(EventFields {
            thread_log_id: 1,
            event_thread_id: 1,
            sequence: 1,
            allocation_id: 1,
            kind: EventKind::Allocated,
            heap_id: 0,
            heap_kind: HeapKind::General,
            freed_after_heap_release: false,
            address: 0x1000,
            size: 32,
            align: 8,
            call_stack: vec![0x2000],
        });
        allocation.resized_size = Some(100_000);
        let mut callers = Callers::default();
        callers.events = vec![allocation];
        snapshot.callers = Some(callers);

        let allocations = AllocationSnapshot::from_source(&snapshot);
        let memory = MemorySnapshot::from_snapshot(&snapshot);

        assert_eq!(
            (
                allocations.hotspots[0].allocations,
                allocations.hotspots[0].allocated_bytes,
                allocations.hotspots[0].live_bytes
            ),
            (1, 32, 100_000)
        );
        assert_eq!(
            memory
                .tiers
                .iter()
                .flat_map(|tier| {
                    tier.buckets.iter().map(|bucket| {
                        (
                            tier.kind,
                            bucket.allocations,
                            bucket.allocated_bytes,
                            bucket.live_allocations,
                            bucket.live_bytes,
                        )
                    })
                })
                .collect::<Vec<_>>(),
            [(MemoryTier::Small, 1, 32, 0, 0), (MemoryTier::Medium, 0, 0, 1, 100_000)]
        );
    }

    #[test]
    fn retained_memory_buckets_preserve_size_alignment_and_live_hotspot_boundaries() {
        let snapshot = crate::allocator_view::Snapshot::new();
        let classes = [64, 128, 4096, 8192].map(|block_bytes| MemorySizeClass {
            block_bytes,
            live_allocations: 0,
            capacity_blocks: 0,
            requested_bytes: 0,
            usable_bytes: 0,
        });
        for (size, align, tier, bucket) in [
            (64, 8, MemoryTier::Small, 64),
            (65, 8, MemoryTier::Small, 128),
            (128, 8, MemoryTier::Small, 128),
            (129, 8, MemoryTier::Small, 4096),
            (1, 64, MemoryTier::Small, 64),
            (1, 65, MemoryTier::Small, 128),
            (1, 4096, MemoryTier::Small, 4096),
            (1, 4097, MemoryTier::Medium, 1),
            (8192, 8, MemoryTier::Small, 8192),
            (8193, 8, MemoryTier::Medium, 14),
            (65536, 8, MemoryTier::Medium, 17),
        ] {
            let allocation = Event::from_fields(EventFields {
                thread_log_id: 1,
                event_thread_id: 1,
                sequence: 1,
                allocation_id: 1,
                kind: EventKind::Allocated,
                heap_id: 1,
                heap_kind: HeapKind::General,
                freed_after_heap_release: false,
                address: 0x1000,
                size,
                align,
                call_stack: vec![0x2000],
            });
            let mut unrelated_free = allocation.clone();
            unrelated_free.kind = EventKind::Deallocated;
            unrelated_free.allocation_id = 2;
            let events = [allocation, unrelated_free];

            let totals = retained_memory_totals(&snapshot, &classes, &HashSet::new(), &events);
            assert_eq!(totals.len(), 1);
            let buckets = &totals[&tier];
            assert_eq!(buckets.len(), 1);
            assert_eq!(
                buckets.keys().copied().collect::<Vec<_>>(),
                [bucket],
                "size {size}, alignment {align}"
            );
            let total = &buckets[&bucket];
            let hotspot = &total.hotspots[events[0].call_stack.as_slice()];
            assert_eq!(
                (
                    total.allocations,
                    total.allocated_bytes,
                    total.live_allocations,
                    total.live_bytes,
                    hotspot.live_bytes
                ),
                (1, size, 1, size, size),
                "size {size}, alignment {align}"
            );
        }
    }

    #[test]
    fn resize_details_keep_the_actor_origin_storage_and_orphan_evidence_separate() {
        for (address, movement) in [(0x1000, "in place"), (0x2000, "moved")] {
            let mut event = Event::from_fields(EventFields {
                thread_log_id: 11,
                event_thread_id: 22,
                sequence: 7,
                allocation_id: 5,
                kind: EventKind::Reallocated,
                heap_id: 9,
                heap_kind: HeapKind::General,
                freed_after_heap_release: false,
                address,
                size: 64,
                align: 16,
                call_stack: Vec::new(),
            });
            event.reallocation = Some(seismograph_rallocator::callers::Resize {
                old_address: 0x1000,
                old_size: 32,
            });
            let mut snapshot = crate::allocator_view::Snapshot::new();
            snapshot.callers = Some(Callers::from_fields(CallersFields {
                session_id: 0,
                total_events: 1,
                lost_events: 0,
                threads: Vec::new(),
                events: vec![event],
                thread_names: Vec::new(),
            }));

            let allocation = AllocationSnapshot::from_source(&snapshot);
            let record = &allocation.records[0];
            assert_eq!(record.correlation(), "orphan resize (no retained allocation)");
            let details = record.details();
            assert!(details[0].contains("actor recorder thread 22") && details[0].contains("sequence 7"));
            assert!(details[1].contains("lifetime #5") && details[1].contains("origin recorder log 11"));
            assert!(details[2].contains(&format!("Address 0x{address:x}")) && details[2].contains("recorded heap key 9"));
            assert!(details[3].contains("correlation keys may repeat"));
            assert!(details[4].contains(&format!("0x1000 / 32 B -> 0x{address:x} / 64 B")) && details[4].contains(movement));
        }
    }

    #[test]
    fn gamma_survivor_allocation_tiers_check_alignment_and_rounded_slice_budget() {
        for (size, align, small, small_align, slice, region, expected) in [
            (0, 0, 1, 4096, 64, 128, MemoryTier::Small),
            (64, 8, 64, 4096, 64, 128, MemoryTier::Small),
            (1, 4096, 4096, 4096, 8192, 16384, MemoryTier::Small),
            (1, 4097, 8192, 4096, 8192, 16384, MemoryTier::Medium),
            (65, 8, 64, 4096, 64, 128, MemoryTier::Medium),
            (128, 8, 64, 4096, 64, 128, MemoryTier::Medium),
            (129, 8, 64, 4096, 64, 128, MemoryTier::Direct),
            (64, 8, 0, 4096, 64, 63, MemoryTier::Direct),
            (65, 8, 0, 4096, 64, 127, MemoryTier::Direct),
            (1, 129, 64, 4096, 128, 256, MemoryTier::Direct),
            (0, 0, 0, 0, 64, 0, MemoryTier::Direct),
        ] {
            assert_eq!(
                allocation_tier(size, align, small, small_align, slice, region),
                expected,
                "{size}/{align}"
            );
        }
        assert_eq!(histogram_bounds(0), (0, 0));
        assert_eq!(histogram_bounds(u64::MAX), (1 << 63, u64::MAX));
    }

    #[test]
    fn gamma_survivor_windows_stack_paths_are_normalized_before_classification() {
        for (filename, primitive, allocation) in [
            (r"C:\SRC\PERFORMABLES\src\sync.rs", true, false),
            (r"C:\SRC\RALLOCATOR\src\alloc.rs", false, true),
            (r"C:\SRC\SEISMOGRAPH\src\lib.rs", true, true),
            (r"C:\RUST\LIBRARY\STD\SRC\thread.rs", true, true),
            (r"C:\SRC\APPLICATION\src\main.rs", false, false),
        ] {
            let lookup = AddressLookup::from_fields(AddressLookupFields {
                address: 1,
                symbol: None,
                filename: Some(filename.into()),
                line: None,
                column: None,
            });
            assert_eq!(is_internal_primitive_frame(Some(&lookup)), primitive, "{filename}");
            assert_eq!(is_internal_allocation_frame(Some(&lookup)), allocation, "{filename}");
        }
    }

    #[test]
    fn gamma_survivor_retained_hotspots_count_only_allocations_and_live_identity_pairs() {
        let snapshot = crate::allocator_view::Snapshot::event_only();
        let classes = [MemorySizeClass {
            block_bytes: 64,
            live_allocations: 0,
            capacity_blocks: 0,
            requested_bytes: 0,
            usable_bytes: 0,
        }];
        let event = |id, kind, size, align| {
            Event::from_fields(EventFields {
                thread_log_id: 1,
                event_thread_id: 2,
                sequence: id,
                allocation_id: id,
                kind,
                heap_id: 1,
                heap_kind: HeapKind::General,
                freed_after_heap_release: false,
                address: 16,
                size,
                align,
                call_stack: vec![42],
            })
        };
        let events = [
            event(1, EventKind::Allocated, 64, 8),
            event(2, EventKind::Allocated, 16, 64),
            event(1, EventKind::Deallocated, 64, 8),
        ];
        let totals = retained_memory_totals(&snapshot, &classes, &HashSet::from([(1, 1)]), &events);
        let bucket = &totals[&MemoryTier::Small][&64];
        assert_eq!(
            (
                bucket.allocations,
                bucket.allocated_bytes,
                bucket.live_allocations,
                bucket.live_bytes
            ),
            (2, 80, 1, 16)
        );
        let hotspot = bucket.hotspots.get(&[42][..]).unwrap();
        assert_eq!(
            (
                hotspot.allocations,
                hotspot.allocated_bytes,
                hotspot.live_allocations,
                hotspot.live_bytes
            ),
            (2, 80, 1, 16)
        );
        assert_eq!(totals.len(), 1);
    }

    #[test]
    fn gamma_survivor_retained_routing_uses_first_topology_and_exact_default_thresholds() {
        let event = |size, align| {
            Event::from_fields(EventFields {
                thread_log_id: 1,
                event_thread_id: 1,
                sequence: 1,
                allocation_id: 1,
                kind: EventKind::Allocated,
                heap_id: 1,
                heap_kind: HeapKind::General,
                freed_after_heap_release: false,
                address: 16,
                size,
                align,
                call_stack: Vec::new(),
            })
        };
        let tier = |snapshot: &crate::allocator_view::Snapshot, classes: &[MemorySizeClass], size, align| {
            let events = [event(size, align)];
            let totals = retained_memory_totals(snapshot, classes, &HashSet::new(), &events);
            assert_eq!(totals.len(), 1);
            *totals.keys().next().unwrap()
        };
        let mut snapshot = crate::allocator_view::Snapshot::event_only();
        for (size, align, expected) in [
            (1, 1, MemoryTier::Medium),
            (1, 65_536, MemoryTier::Medium),
            (1, 65_537, MemoryTier::Direct),
            (1_073_741_824, 8, MemoryTier::Medium),
            (1_073_741_825, 8, MemoryTier::Direct),
        ] {
            assert_eq!(tier(&snapshot, &[], size, align), expected, "{size}/{align}");
        }
        let classes = [MemorySizeClass {
            block_bytes: 8192,
            live_allocations: 0,
            capacity_blocks: 0,
            requested_bytes: 0,
            usable_bytes: 0,
        }];
        assert_eq!(tier(&snapshot, &classes, 4096, 4096), MemoryTier::Small);
        assert_eq!(tier(&snapshot, &classes, 4096, 4097), MemoryTier::Medium);
        snapshot.topology = vec![
            crate::allocator_topology::TopologyRegion {
                region_index: 0,
                base_address: 0,
                region_bytes: 1_073_741_824,
                slice_bytes: 65_536,
                used_bitmap: Vec::new(),
                slices: Vec::new(),
            },
            crate::allocator_topology::TopologyRegion {
                region_index: 1,
                base_address: 0,
                region_bytes: 32_768,
                slice_bytes: 8192,
                used_bitmap: Vec::new(),
                slices: Vec::new(),
            },
        ];
        assert_eq!(tier(&snapshot, &[], 65_536, 65_536), MemoryTier::Medium);
    }

    #[test]
    fn gamma_survivor_io_summary_retains_read_write_kind_counts_and_order() {
        let event = |sequence, timestamp, kind, resource, operation, requested, completed, outcome| RuntimeEvent {
            thread_id: ThreadId::new(1),
            sequence: EventSequence::new(sequence),
            timestamp: EventTimestamp::from_ticks(timestamp),
            kind,
            payload: EventPayload::Io(IoEvent {
                operation_id: IoOperationId::from_raw(operation).unwrap(),
                resource_id: IoResourceId::from_raw(resource).unwrap(),
                buffer_id: None,
                requested_bytes: requested,
                completed_bytes: completed,
                buffer_len: requested,
                buffer_span_count: 1,
                resource_kind: IoResourceKind::File,
                outcome,
            }),
            call_stack: Vec::new(),
        };
        let summary = IoSnapshot::from_events(&Events {
            total_events: 6,
            events: vec![
                event(1, 1, RuntimeEventKind::IoReadStarted, 1, 1, 10, 0, IoOutcome::Pending),
                event(2, 2, RuntimeEventKind::IoWriteStarted, 1, 2, 20, 0, IoOutcome::Pending),
                event(3, 3, RuntimeEventKind::IoReadFinished, 1, 1, 10, 7, IoOutcome::Success),
                event(4, 4, RuntimeEventKind::IoWriteFinished, 1, 2, 20, 3, IoOutcome::Canceled),
                event(5, 5, RuntimeEventKind::IoWriteFinished, 2, 3, 30, 30, IoOutcome::Success),
                event(6, 6, RuntimeEventKind::IoReadFinished, 2, 4, 5, 5, IoOutcome::Success),
            ],
            ..Events::default()
        });
        assert_eq!(
            summary.resources.iter().map(|resource| resource.resource_id).collect::<Vec<_>>(),
            [2, 1]
        );
        let resource = &summary.resources[1];
        assert_eq!(
            (
                resource.events,
                resource.reads,
                resource.writes,
                resource.requested_bytes,
                resource.completed_bytes,
                resource.canceled
            ),
            (4, 1, 1, 30, 10, 1)
        );
        assert_eq!(
            resource
                .operations
                .iter()
                .map(|operation| (operation.operation_id, operation.kind))
                .collect::<Vec<_>>(),
            [(2, IoOperationKind::Write), (1, IoOperationKind::Read)]
        );
        assert_eq!(
            summary.resources[0]
                .operations
                .iter()
                .map(|operation| operation.kind)
                .collect::<Vec<_>>(),
            [IoOperationKind::Read, IoOperationKind::Write]
        );
    }

    #[test]
    fn gamma_survivor_unclassified_io_operation_does_not_drop_later_classified_operations() {
        let event = |operation, kind| RuntimeEvent {
            thread_id: ThreadId::new(1),
            sequence: EventSequence::new(operation),
            timestamp: EventTimestamp::from_ticks(operation),
            kind,
            payload: EventPayload::Io(IoEvent {
                operation_id: IoOperationId::from_raw(operation).unwrap(),
                resource_id: IoResourceId::from_raw(operation).unwrap(),
                buffer_id: None,
                requested_bytes: 12,
                completed_bytes: 0,
                buffer_len: 12,
                buffer_span_count: 1,
                resource_kind: IoResourceKind::File,
                outcome: IoOutcome::Pending,
            }),
            call_stack: Vec::new(),
        };
        let summary = IoSnapshot::from_events(&Events {
            events: vec![event(1, RuntimeEventKind::ArcClone), event(2, RuntimeEventKind::IoWriteStarted)],
            ..Events::default()
        });
        let first = summary.resources.iter().find(|resource| resource.resource_id == 1).unwrap();
        let second = summary.resources.iter().find(|resource| resource.resource_id == 2).unwrap();
        assert!(first.operations.is_empty());
        assert_eq!(
            second
                .operations
                .iter()
                .map(|operation| (operation.operation_id, operation.kind))
                .collect::<Vec<_>>(),
            [(2, IoOperationKind::Write)]
        );
    }

    #[test]
    fn model_enum_navigation_and_labels_cover_every_variant() {
        assert_eq!(
            PrimitiveKind::all().map(|kind| (kind.label(), kind.operations().len())),
            [
                ("Arc", 5),
                ("Mutex", 6),
                ("RwLock", 9),
                ("Barrier", 3),
                ("Condvar", 3),
                ("Notify", 3),
                ("OnceLock / LazyLock", 3),
                ("Channel", 6),
            ]
        );
        assert_eq!(
            [MemoryTier::Small, MemoryTier::Medium, MemoryTier::Direct,].map(|tier| (tier.next(), tier.previous())),
            [
                (MemoryTier::Medium, MemoryTier::Direct),
                (MemoryTier::Direct, MemoryTier::Small),
                (MemoryTier::Small, MemoryTier::Medium),
            ]
        );
        assert_eq!(
            [
                AllocationSort::Allocations,
                AllocationSort::AllocatedBytes,
                AllocationSort::AverageBytes,
                AllocationSort::MaximumBytes,
                AllocationSort::LiveAllocations,
                AllocationSort::LiveBytes,
            ]
            .map(|sort| (sort.next(), sort.previous())),
            [
                (AllocationSort::AllocatedBytes, AllocationSort::LiveBytes),
                (AllocationSort::AverageBytes, AllocationSort::Allocations),
                (AllocationSort::MaximumBytes, AllocationSort::AllocatedBytes),
                (AllocationSort::LiveAllocations, AllocationSort::AverageBytes),
                (AllocationSort::LiveBytes, AllocationSort::MaximumBytes),
                (AllocationSort::Allocations, AllocationSort::LiveAllocations),
            ]
        );
        assert_eq!(
            [
                PrimitiveSort::Events,
                PrimitiveSort::Objects,
                PrimitiveSort::Threads,
                PrimitiveSort::Hotspots,
            ]
            .map(|sort| (sort.next(), sort.previous())),
            [
                (PrimitiveSort::Objects, PrimitiveSort::Hotspots),
                (PrimitiveSort::Threads, PrimitiveSort::Events),
                (PrimitiveSort::Hotspots, PrimitiveSort::Objects),
                (PrimitiveSort::Events, PrimitiveSort::Threads),
            ]
        );
        assert_eq!(
            (AllocationStackFilter::Application.toggle(), AllocationStackFilter::All.toggle()),
            (AllocationStackFilter::All, AllocationStackFilter::Application)
        );
    }

    #[test]
    fn io_and_cache_labels_cover_every_supported_variant() {
        assert_eq!([IoOperationKind::Read.label(), IoOperationKind::Write.label()], ["Read", "Write"]);
        assert_eq!(
            CACHE_EVENT_KINDS.map(cache_event_label),
            [
                "Hit",
                "Miss",
                "Expired",
                "Get error",
                "Inserted",
                "Insert rejected",
                "Insert error",
                "Invalidated",
                "Invalidate error",
                "Cleared",
                "Clear error",
                "Refresh hit",
                "Refresh miss",
                "Refresh error",
                "Evicted",
                "Compute succeeded",
                "Compute failed",
                "Compute returned none",
                "Promotion accepted",
                "Promotion rejected",
                "Promotion failed",
                "Refresh suppressed",
            ]
        );
        assert_eq!(cache_event_label(RuntimeEventKind::MutexAccess), "Unknown");
    }

    #[test]
    fn primitive_operation_metadata_covers_every_variant() {
        let operations = [
            PrimitiveOperationKind::ArcCreate,
            PrimitiveOperationKind::ArcClone,
            PrimitiveOperationKind::ArcDeref,
            PrimitiveOperationKind::ArcDrop,
            PrimitiveOperationKind::ArcRelocate,
            PrimitiveOperationKind::MutexAccess,
            PrimitiveOperationKind::MutexContention,
            PrimitiveOperationKind::MutexRelease,
            PrimitiveOperationKind::RwLockReadAccess,
            PrimitiveOperationKind::RwLockReadContention,
            PrimitiveOperationKind::RwLockReadRelease,
            PrimitiveOperationKind::RwLockWriteAccess,
            PrimitiveOperationKind::RwLockWriteContention,
            PrimitiveOperationKind::RwLockWriteRelease,
            PrimitiveOperationKind::BarrierAccess,
            PrimitiveOperationKind::BarrierContention,
            PrimitiveOperationKind::BarrierRelease,
            PrimitiveOperationKind::CondvarAccess,
            PrimitiveOperationKind::CondvarContention,
            PrimitiveOperationKind::CondvarNotify,
            PrimitiveOperationKind::NotifyAccess,
            PrimitiveOperationKind::NotifyContention,
            PrimitiveOperationKind::NotifySignal,
            PrimitiveOperationKind::OnceAccess,
            PrimitiveOperationKind::OnceContention,
            PrimitiveOperationKind::OnceInitialize,
            PrimitiveOperationKind::ChannelSend,
            PrimitiveOperationKind::ChannelSendContention,
            PrimitiveOperationKind::ChannelReceive,
            PrimitiveOperationKind::ChannelReceiveContention,
            PrimitiveOperationKind::ChannelClose,
            PrimitiveOperationKind::ChannelHighWatermark,
            PrimitiveOperationKind::LockPoisoned,
            PrimitiveOperationKind::LockPoisonObserved,
            PrimitiveOperationKind::LockPoisonCleared,
        ];

        assert_eq!(
            operations.map(PrimitiveOperationKind::label),
            [
                "Create",
                "Clone",
                "Deref",
                "Final drop",
                "Relocate",
                "Acquisition",
                "Contention",
                "Release",
                "Read acquisition",
                "Read contention",
                "Read release",
                "Write acquisition",
                "Write contention",
                "Write release",
                "Completed wait",
                "Blocked wait",
                "Generation release",
                "Completed wait",
                "Blocked wait",
                "Notification",
                "Completed wait",
                "No immediate permit",
                "Notification",
                "Access",
                "Contention",
                "Initialization",
                "Send",
                "Send contention",
                "Receive",
                "Receive wait (empty)",
                "Close",
                "High watermark",
                "Poisoned",
                "Poison observed",
                "Poison cleared",
            ]
        );
        assert_eq!(
            (
                PrimitiveOperationKind::MutexContention.is_contention(),
                PrimitiveOperationKind::ArcClone.is_contention(),
                PrimitiveOperationKind::LockPoisoned.is_lock_poison(),
                PrimitiveOperationKind::ArcClone.is_lock_poison(),
            ),
            (true, false, true, false)
        );
        for kind in PrimitiveKind::all() {
            for operation in operations {
                let _ = kind.identifies(operation.event_kind());
            }
        }
    }

    #[test]
    fn thread_operation_metadata_covers_every_variant() {
        for kind in ThreadOperationKind::ALL {
            assert!(!kind.label().is_empty());
            assert!(!kind.relationship_label().is_empty());
            for related in ThreadOperationKind::ALL {
                let _ = kind.is_related(related.event_kind());
            }
        }
        assert_eq!(ThreadOperationKind::Allocation.label(), "Allocation");
        assert_eq!(ThreadOperationKind::ChannelHighWatermark.label(), "Channel high watermark");
        assert_eq!(
            ThreadOperationKind::Allocation.relationship_label(),
            "Threads that resized or deallocated these allocations"
        );
        assert_eq!(
            ThreadOperationKind::MutexAccess.relationship_label(),
            "Threads (including self) observed on the same Mutex objects"
        );
        assert_eq!(
            (
                ThreadOperationKind::MutexContention.is_contention(),
                ThreadOperationKind::ArcClone.is_contention(),
                ThreadOperationKind::Allocation.is_allocation(),
                ThreadOperationKind::ArcClone.is_allocation(),
                ThreadOperationKind::ArcClone.is_related(RuntimeEventKind::ArcDeref),
                ThreadOperationKind::ArcClone.is_related(RuntimeEventKind::MutexAccess),
            ),
            (true, false, true, false, true, false)
        );
    }

    #[test]
    fn identical_thread_stacks_are_counted() {
        let events = [
            RuntimeEvent {
                thread_id: ThreadId::new(1),
                sequence: EventSequence::new(1),
                timestamp: EventTimestamp::from_ticks(1),
                kind: RuntimeEventKind::ArcClone,
                payload: EventPayload::Object(ObjectId::new(7)),
                call_stack: vec![RuntimeAddress::new(0x1000)],
            },
            RuntimeEvent {
                thread_id: ThreadId::new(1),
                sequence: EventSequence::new(2),
                timestamp: EventTimestamp::from_ticks(2),
                kind: RuntimeEventKind::ArcClone,
                payload: EventPayload::Object(ObjectId::new(7)),
                call_stack: vec![RuntimeAddress::new(0x1000)],
            },
        ];

        let snapshot = ThreadSnapshot::from_events(
            &Events {
                events: events.into(),
                ..Events::default()
            },
            &[],
        );
        let object = &snapshot.threads[0].operations[0].participants[0].objects[0];
        let stack = object.selected_stack().unwrap();
        assert_eq!(
            (stack.count, stack.stack(AllocationStackFilter::All)),
            (2, &["0x0000000000001000".to_owned()][..])
        );
    }

    #[test]
    fn empty_thread_events_have_no_representative_stack() {
        let object = ThreadObject::new(1, 0, 0, Vec::new(), Vec::new());
        assert_eq!((object.selected_stack(), object.related_stack()), (None, None));
    }

    #[test]
    fn compact_stack_sets_preserve_the_first_stack_and_order() {
        let stack = |count| ThreadStack::new(count, vec!["application::run".into()], vec!["application::run".into()]);
        let first = stack(3);
        let second = stack(1);
        let empty = ThreadObject::new(1, 0, 0, Vec::new(), Vec::new());
        let one = ThreadObject::new(1, 0, 0, vec![first.clone()], Vec::new());
        let many = ThreadObject::new(1, 0, 0, vec![first.clone(), second], Vec::new());
        assert_eq!(
            (empty.selected_stack(), one.selected_stack(), many.selected_stack()),
            (None, Some(&first), Some(&first)),
        );
    }

    #[test]
    fn unrelated_operations_on_the_same_object_do_not_link_threads() {
        let events = Events {
            events: [RuntimeEventKind::ArcClone, RuntimeEventKind::MutexAccess]
                .into_iter()
                .enumerate()
                .map(|(index, kind)| RuntimeEvent {
                    thread_id: ThreadId::new(u64::try_from(index).unwrap() + 1),
                    sequence: EventSequence::new(1),
                    timestamp: EventTimestamp::from_ticks(1),
                    kind,
                    payload: EventPayload::Object(ObjectId::new(7)),
                    call_stack: Vec::new(),
                })
                .collect(),
            ..Default::default()
        };
        let snapshot = ThreadSnapshot::from_events(&events, &[]);
        let operations = snapshot
            .threads
            .iter()
            .flat_map(|thread| &thread.operations)
            .filter(|operation| operation.events > 0)
            .map(|operation| (operation.events, operation.objects, operation.participants.len()))
            .collect::<Vec<_>>();
        assert_eq!(operations, [(1, 1, 1), (1, 1, 1)]);
        for thread in &snapshot.threads {
            assert!(
                thread
                    .operations
                    .iter()
                    .flat_map(|operation| &operation.participants)
                    .all(|participant| { participant.thread_id == thread.thread_id })
            );
        }
    }

    #[test]
    fn stack_formatting_filters_internal_frames_and_handles_missing_metadata() {
        let lookups = [
            AddressLookup::from_fields(AddressLookupFields {
                address: 1,
                symbol: Some("<std::alloc::allocate>".into()),
                filename: None,
                line: None,
                column: None,
            }),
            AddressLookup::from_fields(AddressLookupFields {
                address: 2,
                symbol: Some("app::run".into()),
                filename: Some(r"C:\src\app.rs".into()),
                line: Some(7),
                column: None,
            }),
            AddressLookup::from_fields(AddressLookupFields {
                address: 3,
                symbol: None,
                filename: Some(r"C:\src\file.rs".into()),
                line: None,
                column: None,
            }),
        ];
        let lookups = lookups.iter().map(|lookup| (lookup.address, lookup)).collect::<HashMap<_, _>>();

        assert_eq!(
            (
                hotspot_stack(&[1, 2], &lookups, AllocationStackFilter::Application),
                primitive_stack(&[1], &lookups, AllocationStackFilter::Application),
                hotspot_stack(&[1], &lookups, AllocationStackFilter::Application),
                hotspot_stack(&[4], &lookups, AllocationStackFilter::Application),
                format_hotspot_frame(3, lookups.get(&3).copied()),
                format_hotspot_frame(4, None),
            ),
            (
                vec!["app::run (app.rs:7)".to_owned()],
                vec!["No application frames after filtering".to_owned()],
                vec!["No application frames after filtering".to_owned()],
                vec!["0x0000000000000004".to_owned()],
                "0x0000000000000003 (file.rs)".to_owned(),
                "0x0000000000000004".to_owned(),
            )
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "quadratic differential stress test requires native execution")]
    fn thread_object_index_matches_reference_for_every_operation_and_event_order() {
        let mut events = Vec::new();
        for object in 1..=16 {
            for thread in 1..=4 {
                for (index, kind) in ThreadOperationKind::ALL.into_iter().enumerate() {
                    for repetition in 0..=(index % 3) {
                        events.push(RuntimeEvent {
                            thread_id: ThreadId::new(thread),
                            sequence: EventSequence::new(u64::try_from(events.len()).unwrap()),
                            timestamp: EventTimestamp::from_ticks(1),
                            kind: kind.event_kind(),
                            payload: EventPayload::Object(ObjectId::new(object)),
                            call_stack: vec![RuntimeAddress::new(0x1000 + u64::try_from(repetition % 2).unwrap())],
                        });
                    }
                }
            }
        }
        let mut decoded = Events {
            events,
            threads: vec![ThreadLog {
                thread_id: ThreadId::new(99),
                name: "empty thread".into(),
                total_events: 12,
                lost_events: 5,
            }],
            ..Default::default()
        };
        let summarize = |snapshot: ThreadSnapshot| {
            snapshot
                .threads
                .into_iter()
                .flat_map(|thread| {
                    thread.operations.into_iter().map(move |operation| {
                        (
                            thread.thread_id,
                            operation.kind,
                            operation.events,
                            operation.objects,
                            operation
                                .participants
                                .iter()
                                .map(|participant| (participant.thread_id, participant.events, participant.objects.len()))
                                .collect::<Vec<_>>(),
                        )
                    })
                })
                .collect::<Vec<_>>()
        };
        let forward = summarize(ThreadSnapshot::from_events(&decoded, &[]));
        decoded.events.reverse();
        let reversed = summarize(ThreadSnapshot::from_events(&decoded, &[]));
        assert_eq!(forward, reversed);
    }

    #[test]
    fn thread_summary_shares_formatted_stacks_across_objects() {
        let object_count = if cfg!(miri) { 32 } else { 2_000 };
        let events = Events {
            events: (1..=object_count)
                .flat_map(|object| {
                    [1, 2].map(|thread| RuntimeEvent {
                        thread_id: ThreadId::new(thread),
                        sequence: EventSequence::new(object),
                        timestamp: EventTimestamp::from_ticks(object),
                        kind: RuntimeEventKind::ArcClone,
                        payload: EventPayload::Object(ObjectId::new(object)),
                        call_stack: vec![RuntimeAddress::new(0x1000)],
                    })
                })
                .collect(),
            ..Default::default()
        };
        let snapshot = ThreadSnapshot::from_events(&events, &[]);
        for thread in &snapshot.threads {
            let operation = thread
                .operations
                .iter()
                .find(|operation| operation.kind == ThreadOperationKind::ArcClone)
                .unwrap();
            let objects = &operation.participants[0].objects;
            assert_eq!(
                (operation.events, operation.objects, objects.len()),
                (object_count, object_count, usize::try_from(object_count).unwrap())
            );
            let first = objects.first().unwrap().selected_stack().unwrap();
            let last = objects.last().unwrap().related_stack().unwrap();
            assert_eq!(first.stack(AllocationStackFilter::All), last.stack(AllocationStackFilter::All));
        }
    }

    #[test]
    fn thread_snapshot_hides_monitor_internal_threads() {
        let events = Events {
            threads: vec![
                ThreadLog {
                    thread_id: ThreadId::new(1),
                    name: "arty-async-0".into(),
                    total_events: 1,
                    ..ThreadLog::default()
                },
                ThreadLog {
                    thread_id: ThreadId::new(2),
                    name: "seismograph-monitor-client".into(),
                    total_events: 1,
                    ..ThreadLog::default()
                },
            ],
            events: [1_u64, 2]
                .map(|thread| RuntimeEvent {
                    thread_id: ThreadId::new(thread),
                    sequence: EventSequence::new(1),
                    timestamp: EventTimestamp::from_ticks(1),
                    kind: RuntimeEventKind::ArcClone,
                    payload: EventPayload::Object(ObjectId::new(thread)),
                    call_stack: Vec::new(),
                })
                .to_vec(),
            ..Events::default()
        };

        let snapshot = ThreadSnapshot::from_events(&events, &[]);

        assert_eq!(snapshot.hidden_internal_threads, 1);
        assert_eq!(
            snapshot
                .threads
                .iter()
                .map(|thread| (thread.name.as_str(), thread.retained_events))
                .collect::<Vec<_>>(),
            [("arty-async-0", 1)]
        );
    }

    #[test]
    fn allocation_routing_and_histogram_bounds_cover_edges() {
        assert_eq!(
            (
                allocation_tier(1, 1, 64, 4_096, 65_536, 1 << 30),
                allocation_tier(65, 1, 64, 4_096, 65_536, 1 << 30),
                allocation_tier(1, 65_537, 64, 4_096, 65_536, 1 << 30),
                histogram_bucket(0),
                histogram_bucket(1),
                histogram_bounds(0),
                histogram_bounds(1),
                histogram_bounds(64),
            ),
            (
                MemoryTier::Small,
                MemoryTier::Medium,
                MemoryTier::Direct,
                0,
                1,
                (0, 0),
                (1, 1),
                (1 << 63, u64::MAX),
            )
        );
    }

    #[test]
    fn runtime_tasks_resolve_spawn_locations_from_the_runtime_source() {
        let runtime_id = RuntimeId::from_raw(1).unwrap();
        let descriptor = TypeDescriptorId::from_raw(42).unwrap();
        let events = Events {
            events: vec![RuntimeEvent {
                thread_id: ThreadId::new(1),
                sequence: EventSequence::new(1),
                timestamp: EventTimestamp::from_ticks(1),
                kind: RuntimeEventKind::TaskSpawned,
                payload: EventPayload::Runtime(RuntimeEventPayload {
                    runtime_id,
                    worker_id: None,
                    subject_id: 10,
                    related_id: 0,
                    value_0: descriptor.get(),
                    value_1: 1,
                }),
                call_stack: Vec::new(),
            }],
            ..Events::default()
        };
        let source = seismograph_runtime::snapshot::Snapshot {
            runtimes: vec![seismograph_runtime::snapshot::Runtime {
                id: runtime_id,
                name: "runtime".into(),
                configured_workers: 0,
                lifecycle_backtraces: seismograph::recorder::event::BacktraceCapture::Never,
                state: seismograph_runtime::snapshot::RuntimeState::Running,
                created_at: EventTimestamp::from_ticks(1),
                retired_at: None,
                workers: Vec::new(),
                task_locations: vec![seismograph_runtime::snapshot::TaskLocation {
                    type_descriptor: descriptor,
                    file: "src/main.rs".into(),
                    line: 12,
                    column: 34,
                }],
            }],
            task_locations: Vec::new(),
        };

        let snapshot = RuntimeMonitorSnapshot::from_events(&events, Some(&source), &[]);
        let task = snapshot
            .workers
            .iter()
            .flat_map(|worker| &worker.tasks)
            .find(|task| task.task_id == 10)
            .unwrap();

        assert_eq!(task.spawned_at.as_deref(), Some("src/main.rs:12:34"));
    }

    #[test]
    fn runtime_tasks_resolve_spawn_locations_from_the_process_catalog() {
        let runtime_id = RuntimeId::from_raw(1).unwrap();
        let descriptor = TypeDescriptorId::from_raw(42).unwrap();
        let events = Events {
            events: vec![RuntimeEvent {
                thread_id: ThreadId::new(1),
                sequence: EventSequence::new(1),
                timestamp: EventTimestamp::from_ticks(1),
                kind: RuntimeEventKind::TaskSpawned,
                payload: EventPayload::Runtime(RuntimeEventPayload {
                    runtime_id,
                    worker_id: None,
                    subject_id: 10,
                    related_id: 0,
                    value_0: descriptor.get(),
                    value_1: 1,
                }),
                call_stack: Vec::new(),
            }],
            ..Events::default()
        };
        let source = seismograph_runtime::snapshot::Snapshot {
            runtimes: Vec::new(),
            task_locations: vec![seismograph_runtime::snapshot::TaskLocation {
                type_descriptor: descriptor,
                file: "src/stopped.rs".into(),
                line: 12,
                column: 34,
            }],
        };

        let snapshot = RuntimeMonitorSnapshot::from_events(&events, Some(&source), &[]);
        let task = snapshot
            .workers
            .iter()
            .flat_map(|worker| &worker.tasks)
            .find(|task| task.task_id == 10)
            .unwrap();

        assert_eq!(task.spawned_at.as_deref(), Some("src/stopped.rs:12:34"));
    }

    #[test]
    fn late_task_events_retain_the_descriptor_without_the_enqueue_event() {
        let runtime_id = RuntimeId::from_raw(1).unwrap();
        let descriptor = TypeDescriptorId::from_raw(42).unwrap();
        let events = Events {
            events: vec![
                RuntimeEvent {
                    thread_id: ThreadId::new(1),
                    sequence: EventSequence::new(1),
                    timestamp: EventTimestamp::from_ticks(10),
                    kind: RuntimeEventKind::TaskPollStarted,
                    payload: EventPayload::Runtime(RuntimeEventPayload {
                        runtime_id,
                        worker_id: Some(WorkerId::from_raw(2).unwrap()),
                        subject_id: 10,
                        related_id: descriptor.get(),
                        value_0: 0,
                        value_1: 0,
                    }),
                    call_stack: Vec::new(),
                },
                RuntimeEvent {
                    thread_id: ThreadId::new(1),
                    sequence: EventSequence::new(2),
                    timestamp: EventTimestamp::from_ticks(20),
                    kind: RuntimeEventKind::TaskPollFinished,
                    payload: EventPayload::Runtime(RuntimeEventPayload {
                        runtime_id,
                        worker_id: Some(WorkerId::from_raw(2).unwrap()),
                        subject_id: 10,
                        related_id: descriptor.get(),
                        value_0: 10,
                        value_1: 0,
                    }),
                    call_stack: Vec::new(),
                },
            ],
            ..Events::default()
        };
        let source = seismograph_runtime::snapshot::Snapshot {
            runtimes: Vec::new(),
            task_locations: vec![seismograph_runtime::snapshot::TaskLocation {
                type_descriptor: descriptor,
                file: "src/retained.rs".into(),
                line: 12,
                column: 34,
            }],
        };

        let snapshot = RuntimeMonitorSnapshot::from_events(&events, Some(&source), &[]);
        let task = &snapshot.workers[0].tasks[0];
        assert_eq!(
            (task.type_descriptor_id, task.spawned_at.as_deref()),
            (Some(42), Some("src/retained.rs:12:34"))
        );
        assert_eq!(
            (
                snapshot.asynchronous_groups[0].type_descriptor_id,
                snapshot.asynchronous_groups[0].spawned_at.as_deref(),
            ),
            (Some(42), Some("src/retained.rs:12:34"))
        );
    }

    #[test]
    fn sorting_helpers_cover_every_column_and_direction() {
        let operations = PrimitiveGroup {
            kind: PrimitiveKind::Arc,
            events: 0,
            objects: 0,
            contentions: 0,
            operations: vec![
                PrimitiveOperation {
                    kind: PrimitiveOperationKind::ArcClone,
                    events: 1,
                    objects: 2,
                    threads: 3,
                    hotspots: vec![PrimitiveHotspot::new(1, Vec::new(), Vec::new())],
                },
                PrimitiveOperation {
                    kind: PrimitiveOperationKind::ArcDeref,
                    events: 2,
                    objects: 3,
                    threads: 4,
                    hotspots: vec![
                        PrimitiveHotspot::new(1, Vec::new(), Vec::new()),
                        PrimitiveHotspot::new(1, Vec::new(), Vec::new()),
                    ],
                },
            ],
        };
        for sort in [
            PrimitiveSort::Events,
            PrimitiveSort::Objects,
            PrimitiveSort::Threads,
            PrimitiveSort::Hotspots,
        ] {
            assert_eq!(
                sorted_primitive_operations(&operations, sort, false)[0].kind,
                PrimitiveOperationKind::ArcClone
            );
            assert_eq!(
                sorted_primitive_operations(&operations, sort, true)[0].kind,
                PrimitiveOperationKind::ArcDeref
            );
        }

        let hotspot = |allocations, allocated_bytes, live_allocations, live_bytes| AllocationHotspot {
            allocations,
            allocated_bytes,
            max_allocation_bytes: allocated_bytes.checked_div(allocations).unwrap_or_default(),
            live_allocations,
            live_bytes,
            application_stack: Vec::new(),
            complete_stack: Vec::new(),
        };
        let allocations = AllocationSnapshot {
            records: Vec::new(),
            thread_count: 0,
            total_events: 0,
            retained_events: 0,
            lost_events: 0,
            hotspots: vec![hotspot(1, 10, 1, 10), hotspot(2, 40, 2, 40)],
        };
        for sort in [
            AllocationSort::Allocations,
            AllocationSort::AllocatedBytes,
            AllocationSort::AverageBytes,
            AllocationSort::MaximumBytes,
            AllocationSort::LiveAllocations,
            AllocationSort::LiveBytes,
        ] {
            assert_eq!(sorted_allocation_hotspots(&allocations, sort, false)[0].allocations, 1);
            assert_eq!(sorted_allocation_hotspots(&allocations, sort, true)[0].allocations, 2);
        }
        assert_eq!((average_bytes(&hotspot(0, 10, 0, 0)), average_bytes(&hotspot(4, 10, 0, 0))), (0, 2));
    }

    #[test]
    fn snapshot_accessors_cover_empty_and_populated_stacks() {
        let allocation = AllocationHotspot {
            allocations: 1,
            allocated_bytes: 1,
            max_allocation_bytes: 1,
            live_allocations: 1,
            live_bytes: 1,
            application_stack: vec!["app".into()],
            complete_stack: vec!["internal".into(), "app".into()],
        };
        let primitive = PrimitiveHotspot::new(1, Vec::new(), vec!["internal".into()]);
        let object = ThreadObject::new(
            1,
            2,
            3,
            vec![ThreadStack::new(1, vec!["selected".into()], vec!["selected-all".into()])],
            Vec::new(),
        );

        assert_eq!(
            (
                allocation.location(AllocationStackFilter::Application),
                allocation.stack(AllocationStackFilter::All),
                primitive.location(AllocationStackFilter::Application),
                primitive.stack(AllocationStackFilter::All),
                object.hotness(),
                object.selected_stack().unwrap().stack(AllocationStackFilter::Application),
                object.related_stack(),
            ),
            (
                "app",
                &["internal".to_owned(), "app".to_owned()][..],
                "Backtraces disabled",
                &["internal".to_owned()][..],
                5,
                &["selected".to_owned()][..],
                None,
            )
        );
    }

    #[test]
    fn retained_memory_totals_and_task_ids_handle_missing_inputs() {
        let snapshot = crate::allocator_view::Snapshot::new();
        assert!(retained_memory_totals(&snapshot, &[], &HashSet::new(), &[]).is_empty());
        assert_eq!(
            (
                runtime_task_id(RuntimeEventKind::TaskSpawned, 1, 0),
                runtime_task_id(RuntimeEventKind::TaskPollFinished, 2, 0),
                runtime_task_id(RuntimeEventKind::TaskReady, 8, 9),
                runtime_task_id(RuntimeEventKind::TransferStarted, 0, 3),
                runtime_task_id(RuntimeEventKind::InstanceRelocated, 0, 4),
                runtime_task_id(RuntimeEventKind::TransferFinished, 0, 5),
                runtime_task_id(RuntimeEventKind::ArcClone, 6, 7),
                runtime_task_id(RuntimeEventKind::TaskCanceled, 0, 0),
            ),
            (Some(1), Some(2), Some(8), Some(3), Some(4), Some(5), None, None)
        );
    }

    #[test]
    fn median_handles_skewed_odd_samples() {
        assert_eq!(median(&mut ds([100, 1, 2])), Some(d(2)));
    }

    #[test]
    fn median_rounds_even_samples_down() {
        assert_eq!(median(&mut ds([100, 4, 1, 3])), Some(d(3)));
    }

    #[test]
    fn median_distinguishes_absent_and_zero_samples() {
        assert_eq!(
            [median(&mut []), median(&mut ds([0])), median(&mut ds([0, 0]))],
            [None, Some(d(0)), Some(d(0))]
        );
    }

    #[test]
    fn median_handles_maximum_samples_without_overflow() {
        assert_eq!(
            [
                median(&mut ds([u64::MAX])),
                median(&mut ds([u64::MAX, u64::MAX])),
                median(&mut ds([u64::MAX, u64::MAX - 1])),
                median(&mut ds([u64::MAX, 0])),
            ],
            [Some(d(u64::MAX)), Some(d(u64::MAX)), Some(d(u64::MAX - 1)), Some(d(u64::MAX / 2)),]
        );
    }

    #[test]
    fn runtime_execution_metrics_handle_absent_zero_and_populated_samples() {
        let mut empty = ExecutionMetrics::default();
        let mut zero = ExecutionMetrics {
            poll_samples: vec![d(0)],
            ..ExecutionMetrics::default()
        };
        let mut populated = ExecutionMetrics {
            poll_samples: ds([3, 100, 5]).into(),
            ..ExecutionMetrics::default()
        };
        for metrics in [&mut empty, &mut zero, &mut populated] {
            metrics.finish(None);
        }
        assert_eq!(
            [empty, zero, populated].map(|metrics| (metrics.poll_count, metrics.median_poll, metrics.maximum_poll)),
            [(0, None, None), (1, Some(d(0)), Some(d(0))), (3, Some(d(5)), Some(d(100)))]
        );
    }

    #[test]
    fn workerless_lifecycle_events_remain_visible_without_a_runtime_source() {
        let events = [RuntimeEventKind::TaskSpawned, RuntimeEventKind::TaskCanceled]
            .into_iter()
            .enumerate()
            .map(|(index, kind)| RuntimeEvent {
                thread_id: ThreadId::new(1),
                sequence: EventSequence::new(u64::try_from(index).unwrap()),
                timestamp: EventTimestamp::from_ticks(u64::try_from(index).unwrap() + 1),
                kind,
                payload: EventPayload::Runtime(RuntimeEventPayload {
                    runtime_id: RuntimeId::from_raw(1).unwrap(),
                    worker_id: None,
                    subject_id: 10,
                    related_id: 0,
                    value_0: 42,
                    value_1: 0,
                }),
                call_stack: Vec::new(),
            })
            .collect();
        let snapshot = RuntimeMonitorSnapshot::from_events(
            &Events {
                events,
                ..Events::default()
            },
            None,
            &[],
        );
        let group = &snapshot.workers[0];
        assert_eq!(
            (
                snapshot.runtime_events,
                snapshot.source_present,
                group.runtime_id,
                group.worker_id,
                group
                    .tasks
                    .iter()
                    .map(|task| (task.task_id, task.state.as_str(), task.activity.state.as_str()))
                    .collect::<Vec<_>>(),
            ),
            (2, false, 1, None, vec![(10, "Canceled", "Canceled")])
        );
    }

    #[test]
    fn retained_spawn_metadata_does_not_infer_current_activity() {
        let event = RuntimeEvent {
            thread_id: ThreadId::new(1),
            sequence: EventSequence::new(1),
            timestamp: EventTimestamp::from_ticks(1),
            kind: RuntimeEventKind::TaskSpawned,
            payload: EventPayload::Runtime(RuntimeEventPayload {
                runtime_id: RuntimeId::from_raw(1).unwrap(),
                worker_id: None,
                subject_id: 1,
                related_id: 0,
                value_0: 0,
                value_1: 0,
            }),
            call_stack: Vec::new(),
        };

        let snapshot = RuntimeMonitorSnapshot::from_events(
            &Events {
                events: vec![event],
                ..Events::default()
            },
            None,
            &[],
        );
        let task = &snapshot.workers[0].tasks[0];
        assert_eq!(
            (
                task.task_id,
                task.state.as_str(),
                task.activity.state.as_str(),
                task.metrics.poll_count
            ),
            (1, "Ready", "Ready", 0)
        );
    }

    #[test]
    fn allocation_snapshot_without_callers_and_unmatched_deallocation_is_empty() {
        let mut snapshot = crate::allocator_view::Snapshot::new();
        assert_eq!(
            AllocationSnapshot::from_source(&snapshot),
            AllocationSnapshot {
                records: Vec::new(),
                thread_count: 0,
                total_events: 0,
                retained_events: 0,
                lost_events: 0,
                hotspots: Vec::new(),
            }
        );

        let mut event = Event::default();
        event.kind = EventKind::Deallocated;
        snapshot.callers = Some(Callers::from_fields(CallersFields {
            session_id: 0,
            total_events: 1,
            lost_events: 0,
            threads: Vec::new(),
            events: vec![event],
            thread_names: Vec::new(),
        }));
        assert!(AllocationSnapshot::from_source(&snapshot).hotspots.is_empty());
    }

    #[test]
    fn memory_bucket_ranks_equal_counts_by_allocated_bytes() {
        let mut total = MemoryBucketTotal::default();
        total.hotspots.insert(
            &[1],
            MemoryHotspotTotal {
                allocations: 1,
                allocated_bytes: 10,
                ..MemoryHotspotTotal::default()
            },
        );
        total.hotspots.insert(
            &[2],
            MemoryHotspotTotal {
                allocations: 1,
                allocated_bytes: 20,
                ..MemoryHotspotTotal::default()
            },
        );

        assert_eq!(memory_bucket(1, 2, total, &HashMap::new()).hotspots[0].allocated_bytes, 20);
    }

    #[test]
    fn runtime_monitor_applies_lifecycle_and_transfer_events() {
        let event = |sequence, kind, subject_id, related_id| RuntimeEvent {
            thread_id: ThreadId::new(1),
            sequence: EventSequence::new(sequence),
            timestamp: EventTimestamp::from_ticks(sequence),
            kind,
            payload: EventPayload::Runtime(RuntimeEventPayload {
                runtime_id: RuntimeId::from_raw(1).unwrap(),
                worker_id: Some(WorkerId::from_raw(1).unwrap()),
                subject_id,
                related_id,
                value_0: 0,
                value_1: 0,
            }),
            call_stack: Vec::new(),
        };
        let events = vec![
            event(1, RuntimeEventKind::TaskSpawned, 1, 0),
            event(2, RuntimeEventKind::TaskEnqueued, 1, 0),
            event(3, RuntimeEventKind::TaskMaterialized, 1, 0),
            event(4, RuntimeEventKind::TransferStarted, 0, 1),
            event(5, RuntimeEventKind::InstanceRelocated, 0, 1),
            event(6, RuntimeEventKind::TransferFinished, 0, 1),
            event(7, RuntimeEventKind::TaskCanceled, 1, 0),
            event(8, RuntimeEventKind::TaskSpawned, 2, 0),
            event(9, RuntimeEventKind::TaskPanicked, 2, 0),
            event(10, RuntimeEventKind::TaskSpawned, 3, 0),
            event(11, RuntimeEventKind::TaskCompleted, 3, 0),
            event(12, RuntimeEventKind::RuntimeCreated, 0, 0),
            RuntimeEvent {
                thread_id: ThreadId::new(1),
                sequence: EventSequence::new(13),
                timestamp: EventTimestamp::from_ticks(13),
                kind: RuntimeEventKind::ArcClone,
                payload: EventPayload::Object(ObjectId::new(9)),
                call_stack: Vec::new(),
            },
        ];

        let snapshot = RuntimeMonitorSnapshot::from_events(
            &Events {
                clock: EventClock::Unspecified,
                total_events: 13,
                lost_events: 0,
                recording: Policies::default(),
                threads: Vec::new(),
                events,
            },
            None,
            &[],
        );
        let tasks = &snapshot.workers[0].tasks;

        assert_eq!(
            tasks
                .iter()
                .map(|task| {
                    (
                        task.task_id,
                        task.state.as_str(),
                        task.worker_ids.as_slice(),
                        task.metrics.poll_count,
                    )
                })
                .collect::<Vec<_>>(),
            vec![
                (1, "Canceled", &[1][..], 0),
                (2, "Panicked", &[1][..], 0),
                (3, "Completed", &[1][..], 0)
            ]
        );
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "the single assertion compares the complete memory snapshot fixture"
    )]
    fn memory_snapshot_summarizes_regions_and_slices() {
        let mut snapshot = crate::allocator_view::Snapshot::new();
        snapshot.stats.live_bytes = 10;
        snapshot.stats.peak_live_bytes = 20;
        snapshot.stats.mapped_bytes = 30;
        snapshot.stats.allocations = 40;
        snapshot.regions.push(crate::allocator_view::Region {
            reserved_bytes: 1_024,
            used_slices: 3,
            free_slices: 13,
            ..crate::allocator_view::Region::default()
        });
        let mut topology = crate::allocator_topology::TopologyRegion {
            slice_bytes: 64 * 1024,
            ..crate::allocator_topology::TopologyRegion::default()
        };
        for kind in [
            crate::allocator_topology::SliceKind::Small,
            crate::allocator_topology::SliceKind::Medium,
            crate::allocator_topology::SliceKind::Medium,
            crate::allocator_topology::SliceKind::Bump,
            crate::allocator_topology::SliceKind::Unknown,
            crate::allocator_topology::SliceKind::Unknown,
        ] {
            let mut slice = crate::allocator_topology::Slice {
                kind,
                ..crate::allocator_topology::Slice::default()
            };
            if kind == crate::allocator_topology::SliceKind::Small {
                slice.segments.push(crate::allocator_topology::Segment {
                    index: 0,
                    class_index: 2,
                    context: false,
                    live_blocks: 0,
                    usable_blocks: 100,
                    utilization_tracked: false,
                });
            }
            if kind == crate::allocator_topology::SliceKind::Medium {
                slice.span_slices = 2;
                slice.requested_bytes = 80_000;
                slice.usable_bytes = 96_000;
            }
            topology.slices.push(slice);
        }
        snapshot.topology.push(topology);
        snapshot.size_classes.push(crate::allocator_view::SizeClass {
            class_index: 2,
            block_bytes: 64,
            live_allocations: crate::allocator_view::Estimate {
                value: 25,
                lower_bound: 24,
                upper_bound: 26,
            },
            requested_bytes: crate::allocator_view::Estimate {
                value: 1_200,
                lower_bound: 1_100,
                upper_bound: 1_300,
            },
            usable_bytes: crate::allocator_view::Estimate {
                value: 1_600,
                lower_bound: 1_536,
                upper_bound: 1_664,
            },
        });

        assert_eq!(
            MemorySnapshot::from_snapshot(&snapshot),
            MemorySnapshot {
                live_bytes: 10,
                peak_live_bytes: 20,
                peak_live_bytes_scope: crate::allocator_view::PeakLiveBytesScope::Unavailable,
                mapped_bytes: 30,
                allocations: 40,
                reserved_bytes: 1_024,
                used_slices: 3,
                free_slices: 13,
                slice_bytes: 64 * 1024,
                small_slices: 1,
                medium_slices: 2,
                bump_slices: 1,
                unknown_slices: 2,
                regions: vec![MemoryRegion {
                    index: 0,
                    reserved_bytes: 1_024,
                    used_slices: 3,
                    free_slices: 13,
                }],
                size_classes: vec![MemorySizeClass {
                    block_bytes: 64,
                    live_allocations: 25,
                    capacity_blocks: 100,
                    requested_bytes: 1_200,
                    usable_bytes: 1_600,
                }],
                medium_allocations: MediumAllocations {
                    count: 2,
                    requested_bytes: 160_000,
                    usable_bytes: 192_000,
                    span_slices: 4,
                    largest_requested_bytes: 80_000,
                },
                tiers: vec![
                    MemoryTierData {
                        kind: MemoryTier::Small,
                        current_allocations: 25,
                        current_bytes: 1_200,
                        buckets: vec![MemoryBucket {
                            lower_bytes: 1,
                            upper_bytes: 64,
                            allocations: 0,
                            allocated_bytes: 0,
                            live_allocations: 0,
                            live_bytes: 0,
                            topology_live_allocations: Some(25),
                            capacity_blocks: Some(100),
                            requested_bytes: Some(1_200),
                            usable_bytes: Some(1_600),
                            hotspots: Vec::new(),
                        }],
                    },
                    MemoryTierData {
                        kind: MemoryTier::Medium,
                        current_allocations: 2,
                        current_bytes: 160_000,
                        buckets: Vec::new(),
                    },
                    MemoryTierData {
                        kind: MemoryTier::Direct,
                        current_allocations: 0,
                        current_bytes: 0,
                        buckets: Vec::new(),
                    },
                ],
            }
        );
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "the single assertion covers every retained allocation routing boundary"
    )]
    fn memory_snapshot_groups_retained_allocations_by_routing_shape() {
        let mut snapshot = crate::allocator_view::Snapshot::new();
        snapshot.size_classes.push(crate::allocator_view::SizeClass {
            class_index: 0,
            block_bytes: 64,
            live_allocations: crate::allocator_view::Estimate::default(),
            requested_bytes: crate::allocator_view::Estimate::default(),
            usable_bytes: crate::allocator_view::Estimate::default(),
        });
        snapshot.size_classes.push(crate::allocator_view::SizeClass {
            class_index: 1,
            block_bytes: 4_096,
            live_allocations: crate::allocator_view::Estimate::default(),
            requested_bytes: crate::allocator_view::Estimate::default(),
            usable_bytes: crate::allocator_view::Estimate::default(),
        });
        let event = |allocation_id, size, align, address| {
            Event::from_fields(EventFields {
                thread_log_id: 1,
                event_thread_id: 1,
                sequence: allocation_id,
                allocation_id,
                kind: EventKind::Allocated,
                heap_id: 1,
                heap_kind: HeapKind::General,
                freed_after_heap_release: false,
                address: allocation_id * 16,
                size,
                align,
                call_stack: vec![address],
            })
        };
        snapshot.callers = Some(Callers::from_fields(CallersFields {
            session_id: 1,
            total_events: 7,
            lost_events: 0,
            threads: Vec::new(),
            events: vec![
                event(1, 32, 8, 0x1000),
                event(2, 100_000, 8, 0x2000),
                event(3, 32, 128 * 1024, 0x3000),
                event(4, 2_000, 2_048, 0x1000),
                event(5, 64, 65_540, 0x3000),
                event(6, 3_000_000, 8, 0x2000),
                event(7, 2_048, 8_192, 0x2000),
            ],
            thread_names: Vec::new(),
        }));
        snapshot.addresses = [("app::small", 0x1000), ("app::medium", 0x2000), ("app::direct", 0x3000)]
            .into_iter()
            .map(|(symbol, address)| {
                AddressLookup::from_fields(AddressLookupFields {
                    address,
                    symbol: Some(symbol.into()),
                    filename: None,
                    line: None,
                    column: None,
                })
            })
            .collect();

        let memory = MemorySnapshot::from_snapshot(&snapshot);

        assert_eq!(
            memory
                .tiers
                .iter()
                .map(|tier| {
                    (
                        tier.kind,
                        tier.buckets
                            .iter()
                            .map(|bucket| {
                                (
                                    bucket.lower_bytes,
                                    bucket.upper_bytes,
                                    bucket.allocations,
                                    bucket.allocated_bytes,
                                    bucket.live_allocations,
                                    bucket.live_bytes,
                                    bucket.hotspots[0].location(AllocationStackFilter::Application),
                                )
                            })
                            .collect::<Vec<_>>(),
                    )
                })
                .collect::<Vec<_>>(),
            vec![
                (
                    MemoryTier::Small,
                    vec![(1, 64, 1, 32, 1, 32, "app::small"), (65, 4_096, 1, 2_000, 1, 2_000, "app::small"),],
                ),
                (
                    MemoryTier::Medium,
                    vec![
                        (2_048, 4_095, 1, 2_048, 1, 2_048, "app::medium"),
                        (65_536, 131_071, 1, 100_000, 1, 100_000, "app::medium"),
                        (2_097_152, 4_194_303, 1, 3_000_000, 1, 3_000_000, "app::medium"),
                    ],
                ),
                (
                    MemoryTier::Direct,
                    vec![(32, 63, 1, 32, 1, 32, "app::direct"), (64, 127, 1, 64, 1, 64, "app::direct"),],
                ),
            ]
        );
    }

    #[test]
    fn every_internal_frame_marker_is_filtered_independently() {
        let lookup = |symbol: Option<&str>, filename: Option<&str>| {
            AddressLookup::from_fields(AddressLookupFields {
                address: 1,
                symbol: symbol.map(str::to_owned),
                filename: filename.map(str::to_owned),
                line: None,
                column: None,
            })
        };
        let primitive_symbols = [
            "performables::operation",
            "seismograph::record",
            "seismograph::recorder::try_record",
            "std::thread::spawn",
            "alloc::vec::Vec",
            "core::option::Option",
            "backtrace::trace",
        ];
        let primitive_files = [
            "/repo/performables/src/lib.rs",
            "/repo/seismograph/src/lib.rs",
            "/rust/library/std/src/thread.rs",
            "/rust/library/alloc/src/vec.rs",
            "/rust/library/core/src/option.rs",
        ];
        let allocation_symbols = [
            "rallocator::allocate",
            "seismograph::record",
            "seismograph::recorder::try_record",
            "seismograph_rallocator::capture",
            "std::alloc::alloc",
            "alloc::alloc::alloc",
            "core::ptr::write",
        ];
        let allocation_files = [
            "/repo/rallocator/src/lib.rs",
            "/repo/seismograph/src/lib.rs",
            "/repo/seismograph_rallocator/src/lib.rs",
            "/rust/library/std/src/alloc.rs",
            "/rust/library/alloc/src/alloc.rs",
            "/rust/library/core/src/ptr.rs",
        ];

        assert_eq!(
            (
                primitive_symbols.map(|symbol| is_internal_primitive_frame(Some(&lookup(Some(symbol), None)))),
                primitive_files.map(|filename| is_internal_primitive_frame(Some(&lookup(None, Some(filename))))),
                allocation_symbols.map(|symbol| is_internal_allocation_frame(Some(&lookup(Some(symbol), None)))),
                allocation_files.map(|filename| is_internal_allocation_frame(Some(&lookup(None, Some(filename))))),
                is_internal_primitive_frame(Some(&lookup(Some("app::run"), Some("/repo/app.rs")))),
                is_internal_allocation_frame(Some(&lookup(Some("app::run"), Some("/repo/app.rs")))),
            ),
            ([true; 7], [true; 5], [true; 7], [true; 6], false, false)
        );
    }

    #[test]
    fn allocation_liveness_pairs_remote_frees_before_allocations_by_owner_and_id() {
        let mut snapshot = crate::allocator_view::Snapshot::new();
        let event = |owner, thread, sequence, kind, size, stack| {
            Event::from_fields(EventFields {
                thread_log_id: owner,
                event_thread_id: thread,
                sequence,
                allocation_id: 7,
                kind,
                heap_id: 1,
                heap_kind: HeapKind::General,
                freed_after_heap_release: false,
                address: 0x1000,
                size,
                align: 8,
                call_stack: vec![stack],
            })
        };
        snapshot.callers = Some(Callers::from_fields(CallersFields {
            session_id: 1,
            total_events: 3,
            lost_events: 0,
            threads: Vec::new(),
            events: vec![
                event(1, 2, 1, EventKind::Deallocated, 65_536, 0x3000),
                event(1, 1, 100, EventKind::Allocated, 65_536, 0x1000),
                event(2, 2, 100, EventKind::Allocated, 32, 0x2000),
            ],
            thread_names: Vec::new(),
        }));
        let allocations = AllocationSnapshot::from_source(&snapshot);
        assert_eq!(
            allocations
                .hotspots
                .iter()
                .map(|hotspot| (hotspot.allocated_bytes, hotspot.live_allocations, hotspot.live_bytes))
                .collect::<Vec<_>>(),
            [(65_536, 0, 0), (32, 1, 32)],
        );
    }

    #[test]
    fn allocation_snapshot_ranks_hotspots_by_count_then_bytes() {
        let mut snapshot = crate::allocator_view::Snapshot::new();
        let event = |allocation_id, kind, size, call_stack| {
            Event::from_fields(EventFields {
                thread_log_id: 1,
                event_thread_id: 1,
                sequence: allocation_id,
                allocation_id,
                kind,
                heap_id: 1,
                heap_kind: HeapKind::General,
                freed_after_heap_release: false,
                address: allocation_id * 16,
                size,
                align: 8,
                call_stack,
            })
        };
        snapshot.callers = Some(Callers::from_fields(CallersFields {
            session_id: 7,
            total_events: 4,
            lost_events: 0,
            threads: Vec::new(),
            events: vec![
                event(1, EventKind::Allocated, 64, vec![0x3000, 0x1000]),
                event(2, EventKind::Allocated, 32, vec![0x3000, 0x1000]),
                event(1, EventKind::Deallocated, 64, Vec::new()),
                event(3, EventKind::Allocated, 4_096, vec![0x2000]),
            ],
            thread_names: Vec::new(),
        }));
        snapshot.addresses.push(AddressLookup::from_fields(AddressLookupFields {
            address: 0x1000,
            symbol: Some("app::small_allocations".into()),
            filename: Some(r"C:\src\app.rs".into()),
            line: Some(42),
            column: None,
        }));
        snapshot.addresses.push(AddressLookup::from_fields(AddressLookupFields {
            address: 0x2000,
            symbol: Some("app::large_allocation".into()),
            filename: Some(r"C:\src\large.rs".into()),
            line: Some(9),
            column: None,
        }));
        snapshot.addresses.push(AddressLookup::from_fields(AddressLookupFields {
            address: 0x3000,
            symbol: Some("rallocator::allocator::allocate".into()),
            filename: Some(r"C:\src\rallocator\src\allocator.rs".into()),
            line: Some(100),
            column: None,
        }));

        let mut actual = AllocationSnapshot::from_source(&snapshot);
        assert_eq!(
            actual
                .records
                .iter()
                .map(seismograph_model::allocations::AllocationRecord::operation)
                .collect::<Vec<_>>(),
            ["alloc", "alloc", "free", "alloc"]
        );
        actual.records.clear();
        assert_eq!(
            actual,
            AllocationSnapshot {
                records: Vec::new(),
                thread_count: 0,
                total_events: 4,
                retained_events: 4,
                lost_events: 0,
                hotspots: vec![
                    AllocationHotspot {
                        allocations: 2,
                        allocated_bytes: 96,
                        max_allocation_bytes: 64,
                        live_allocations: 1,
                        live_bytes: 32,
                        application_stack: vec!["app::small_allocations (app.rs:42)".into()],
                        complete_stack: vec![
                            "rallocator::allocator::allocate (allocator.rs:100)".into(),
                            "app::small_allocations (app.rs:42)".into(),
                        ],
                    },
                    AllocationHotspot {
                        allocations: 1,
                        allocated_bytes: 4_096,
                        max_allocation_bytes: 4_096,
                        live_allocations: 1,
                        live_bytes: 4_096,
                        application_stack: vec!["app::large_allocation (large.rs:9)".into()],
                        complete_stack: vec!["app::large_allocation (large.rs:9)".into()],
                    },
                ],
            }
        );
    }

    #[test]
    fn primitive_snapshot_aggregates_operations_and_application_stacks() {
        let event = |thread, sequence, object, kind, stack: Vec<u64>| RuntimeEvent {
            thread_id: ThreadId::new(thread),
            sequence: EventSequence::new(sequence),
            timestamp: EventTimestamp::from_ticks(sequence),
            kind,
            payload: EventPayload::Object(ObjectId::new(object)),
            call_stack: stack.into_iter().map(RuntimeAddress::new).collect(),
        };
        let events = vec![
            event(1, 1, 42, RuntimeEventKind::ArcDeref, vec![0x3000, 0x1000]),
            event(2, 1, 42, RuntimeEventKind::ArcDeref, vec![0x3000, 0x1000]),
            event(1, 2, 43, RuntimeEventKind::ArcClone, vec![0x2000]),
        ];
        let addresses = vec![
            AddressLookup::from_fields(AddressLookupFields {
                address: 0x1000,
                symbol: Some("app::read_shared".into()),
                filename: Some(r"C:\src\app.rs".into()),
                line: Some(10),
                column: None,
            }),
            AddressLookup::from_fields(AddressLookupFields {
                address: 0x2000,
                symbol: Some("app::clone_shared".into()),
                filename: Some(r"C:\src\app.rs".into()),
                line: Some(20),
                column: None,
            }),
            AddressLookup::from_fields(AddressLookupFields {
                address: 0x3000,
                symbol: Some("performables::arc::Arc::deref".into()),
                filename: Some(r"C:\src\performables\src\arc\mod.rs".into()),
                line: Some(708),
                column: None,
            }),
        ];

        let snapshot = PrimitiveSnapshot::from_events(3, 0, &events, &addresses);

        assert_eq!(
            snapshot.groups[0],
            PrimitiveGroup {
                kind: PrimitiveKind::Arc,
                events: 3,
                objects: 2,
                contentions: 0,
                operations: vec![
                    PrimitiveOperation {
                        kind: PrimitiveOperationKind::ArcCreate,
                        events: 0,
                        objects: 0,
                        threads: 0,
                        hotspots: Vec::new(),
                    },
                    PrimitiveOperation {
                        kind: PrimitiveOperationKind::ArcClone,
                        events: 1,
                        objects: 1,
                        threads: 1,
                        hotspots: vec![PrimitiveHotspot::new(
                            1,
                            vec!["app::clone_shared (app.rs:20)".into()],
                            vec!["app::clone_shared (app.rs:20)".into()],
                        )],
                    },
                    PrimitiveOperation {
                        kind: PrimitiveOperationKind::ArcDeref,
                        events: 2,
                        objects: 1,
                        threads: 2,
                        hotspots: vec![PrimitiveHotspot::new(
                            2,
                            vec!["app::read_shared (app.rs:10)".into()],
                            vec![
                                "performables::arc::Arc::deref (mod.rs:708)".into(),
                                "app::read_shared (app.rs:10)".into(),
                            ],
                        )],
                    },
                    PrimitiveOperation {
                        kind: PrimitiveOperationKind::ArcDrop,
                        events: 0,
                        objects: 0,
                        threads: 0,
                        hotspots: Vec::new(),
                    },
                    PrimitiveOperation {
                        kind: PrimitiveOperationKind::ArcRelocate,
                        events: 0,
                        objects: 0,
                        threads: 0,
                        hotspots: Vec::new(),
                    },
                ],
            }
        );
    }

    #[test]
    fn primitive_snapshot_counts_contentions_by_type() {
        let event = |sequence, object, kind| RuntimeEvent {
            thread_id: ThreadId::new(1),
            sequence: EventSequence::new(sequence),
            timestamp: EventTimestamp::from_ticks(sequence),
            kind,
            payload: EventPayload::Object(ObjectId::new(object)),
            call_stack: Vec::new(),
        };
        let events = vec![
            event(1, 10, RuntimeEventKind::MutexContention),
            event(2, 10, RuntimeEventKind::MutexContention),
            event(3, 20, RuntimeEventKind::RwLockReadContention),
            event(4, 20, RuntimeEventKind::RwLockWriteContention),
            event(5, 20, RuntimeEventKind::RwLockReadAccess),
        ];

        let snapshot = PrimitiveSnapshot::from_events(5, 0, &events, &[]);

        assert_eq!(
            snapshot
                .groups
                .iter()
                .map(|group| (group.kind, group.contentions))
                .collect::<Vec<_>>(),
            vec![(PrimitiveKind::RwLock, 2), (PrimitiveKind::Mutex, 2)]
        );
    }

    #[test]
    fn primitive_snapshot_omits_empty_types_and_operations() {
        let event = RuntimeEvent {
            thread_id: ThreadId::new(1),
            sequence: EventSequence::new(1),
            timestamp: EventTimestamp::from_ticks(1),
            kind: RuntimeEventKind::MutexContention,
            payload: EventPayload::Object(ObjectId::new(10)),
            call_stack: Vec::new(),
        };

        let snapshot = PrimitiveSnapshot::from_events(1, 0, &[event], &[]);

        assert_eq!(snapshot.groups.len(), 1);
        assert_eq!(snapshot.groups[0].kind, PrimitiveKind::Mutex);
        assert_eq!(
            sorted_primitive_operations(&snapshot.groups[0], PrimitiveSort::Events, true)
                .iter()
                .map(|operation| operation.kind)
                .collect::<Vec<_>>(),
            [PrimitiveOperationKind::MutexContention]
        );
    }

    #[test]
    fn channel_receive_waits_remain_visible_without_counting_as_contention() {
        let events = [RuntimeEventKind::ChannelReceiveContention, RuntimeEventKind::ChannelSendContention]
            .into_iter()
            .map(|kind| RuntimeEvent {
                thread_id: ThreadId::new(1),
                sequence: EventSequence::new(1),
                timestamp: EventTimestamp::from_ticks(1),
                kind,
                payload: EventPayload::Object(ObjectId::new(7)),
                call_stack: Vec::new(),
            })
            .collect::<Vec<_>>();
        let snapshot = PrimitiveSnapshot::from_events(2, 0, &events, &[]);
        let channel = snapshot.groups.iter().find(|group| group.kind == PrimitiveKind::Channel).unwrap();
        let receive = channel
            .operations
            .iter()
            .find(|operation| operation.kind == PrimitiveOperationKind::ChannelReceiveContention)
            .unwrap();
        assert_eq!(
            (channel.events, channel.contentions, receive.events, receive.kind.is_contention()),
            (2, 1, 1, false)
        );
        assert!(!ThreadOperationKind::ChannelReceiveContention.is_contention());
        assert!(ThreadOperationKind::ChannelSendContention.is_contention());
    }

    #[test]
    fn thread_snapshot_links_same_thread_allocations_and_channels() {
        use seismograph::recorder::alloc::{Allocation, AllocationId, EventThreadId, HeapId, HeapKind as RecordedHeapKind};

        let events = [
            (10, RuntimeEventKind::Allocation),
            (10, RuntimeEventKind::Deallocation),
            (20, RuntimeEventKind::ChannelSend),
            (20, RuntimeEventKind::ChannelReceive),
        ]
        .into_iter()
        .enumerate()
        .map(|(index, (object, kind))| RuntimeEvent {
            thread_id: ThreadId::new(1),
            sequence: EventSequence::new(u64::try_from(index).unwrap()),
            timestamp: EventTimestamp::from_ticks(1),
            kind,
            payload: if matches!(kind, RuntimeEventKind::Allocation | RuntimeEventKind::Deallocation) {
                EventPayload::Allocation(Allocation {
                    allocation_id: AllocationId::new(object),
                    event_thread_id: EventThreadId::new(0),
                    heap_id: HeapId::new(0),
                    heap_kind: RecordedHeapKind::General,
                    freed_after_heap_release: false,
                    address: RuntimeAddress::new(0x1000),
                    size: 64,
                    alignment: 8,
                })
            } else {
                EventPayload::Object(ObjectId::new(object))
            },
            call_stack: vec![RuntimeAddress::new(0x1000)],
        })
        .collect();
        let decoded = Events {
            events,
            ..Events::default()
        };
        let snapshot = ThreadSnapshot::from_events(&decoded, &[]);
        let prepared = super::super::snapshot::prepare(seismograph::snapshot::DecodedSnapshot {
            events: decoded,
            ..Default::default()
        })
        .unwrap();
        assert_eq!(prepared.model.thread_summary(), &snapshot);
        let interactions = snapshot.threads[0]
            .operations
            .iter()
            .filter(|operation| operation.events > 0)
            .map(|operation| {
                let participant = &operation.participants[0];
                let object = &participant.objects[0];
                (
                    operation.kind,
                    participant.thread_id,
                    object.object_id,
                    object.selected_events,
                    object.related_events,
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            interactions,
            [
                (ThreadOperationKind::Allocation, 1, 10, 1, 1),
                (ThreadOperationKind::Deallocation, 1, 10, 1, 1),
                (ThreadOperationKind::ChannelSend, 1, 20, 1, 2),
                (ThreadOperationKind::ChannelReceive, 1, 20, 1, 2),
            ]
        );
    }

    #[test]
    fn lock_poison_events_correlate_with_their_lock_object_group() {
        let event = |sequence, object, kind| RuntimeEvent {
            thread_id: ThreadId::new(1),
            sequence: EventSequence::new(sequence),
            timestamp: EventTimestamp::from_ticks(sequence),
            kind,
            payload: EventPayload::Object(ObjectId::new(object)),
            call_stack: Vec::new(),
        };
        let events = vec![
            event(1, 10, RuntimeEventKind::MutexAccess),
            event(2, 10, RuntimeEventKind::LockPoisoned),
            event(3, 20, RuntimeEventKind::RwLockWriteAccess),
            event(4, 20, RuntimeEventKind::LockPoisonObserved),
        ];

        let snapshot = PrimitiveSnapshot::from_events(4, 0, &events, &[]);
        let mutex = snapshot.groups.iter().find(|group| group.kind == PrimitiveKind::Mutex).unwrap();
        let rw_lock = snapshot.groups.iter().find(|group| group.kind == PrimitiveKind::RwLock).unwrap();
        let mutex_poisoned = mutex
            .operations
            .iter()
            .find(|operation| operation.kind == PrimitiveOperationKind::LockPoisoned)
            .unwrap();
        let mutex_observed = mutex
            .operations
            .iter()
            .find(|operation| operation.kind == PrimitiveOperationKind::LockPoisonObserved)
            .unwrap();
        let rw_poisoned = rw_lock
            .operations
            .iter()
            .find(|operation| operation.kind == PrimitiveOperationKind::LockPoisoned)
            .unwrap();
        let rw_observed = rw_lock
            .operations
            .iter()
            .find(|operation| operation.kind == PrimitiveOperationKind::LockPoisonObserved)
            .unwrap();

        assert_eq!(
            (
                mutex.objects,
                mutex_poisoned.events,
                mutex_observed.events,
                rw_lock.objects,
                rw_poisoned.events,
                rw_observed.events,
            ),
            (1, 1, 0, 1, 0, 1)
        );
    }

    #[test]
    fn runtime_snapshot_keeps_events_without_allocator_addresses() {
        let decoded = seismograph::snapshot::DecodedSnapshot {
            symbols: Vec::new(),
            capture_duration_nanos: 0,
            events: Events {
                clock: EventClock::ProcessMonotonic,
                total_events: 1,
                lost_events: 0,
                recording: Policies::default(),
                threads: vec![ThreadLog {
                    thread_id: ThreadId::new(1),
                    total_events: 1,
                    lost_events: 0,
                    name: "worker".into(),
                }],
                events: vec![RuntimeEvent {
                    thread_id: ThreadId::new(1),
                    sequence: EventSequence::new(1),
                    timestamp: EventTimestamp::from_ticks(1),
                    kind: RuntimeEventKind::ArcDeref,
                    payload: EventPayload::Object(ObjectId::new(7)),
                    call_stack: vec![RuntimeAddress::new(0x1000)],
                }],
            },
            sources: Vec::new(),
        };

        let runtime = RuntimeSnapshot::from_events(&decoded, &[], None);

        assert_eq!(
            (
                runtime
                    .model
                    .primitives()
                    .groups
                    .iter()
                    .flat_map(|group| &group.operations)
                    .map(|operation| operation.events)
                    .sum::<u64>(),
                runtime.model.thread_summary().threads.len(),
            ),
            (1, 1)
        );
    }

    #[test]
    fn io_and_cache_snapshots_aggregate_resources_operations_and_outcomes() {
        let event = |sequence, timestamp, kind, payload| RuntimeEvent {
            thread_id: ThreadId::new(7),
            sequence: EventSequence::new(sequence),
            timestamp: EventTimestamp::from_ticks(timestamp),
            kind,
            payload,
            call_stack: Vec::new(),
        };
        let io = |operation, resource, requested, completed, outcome| {
            EventPayload::Io(IoEvent {
                operation_id: IoOperationId::from_raw(operation).unwrap(),
                resource_id: IoResourceId::from_raw(resource).unwrap(),
                buffer_id: None,
                requested_bytes: requested,
                completed_bytes: completed,
                buffer_len: requested,
                buffer_span_count: 1,
                resource_kind: if resource == 1 {
                    IoResourceKind::File
                } else {
                    IoResourceKind::TcpStream
                },
                outcome,
            })
        };
        let cache = |tier, fallback| {
            EventPayload::Numeric(NumericEvent {
                object_id: ObjectId::new(tier),
                value: u64::from(fallback),
            })
        };
        let events = Events {
            clock: EventClock::ProcessMonotonic,
            total_events: 10,
            lost_events: 1,
            recording: Policies::default(),
            threads: Vec::new(),
            events: vec![
                event(1, 10, RuntimeEventKind::IoReadStarted, io(1, 1, 100, 0, IoOutcome::Pending)),
                event(2, 30, RuntimeEventKind::IoReadFinished, io(1, 1, 100, 80, IoOutcome::Success)),
                event(3, 20, RuntimeEventKind::IoWriteStarted, io(2, 2, 50, 0, IoOutcome::Pending)),
                event(4, 40, RuntimeEventKind::IoWriteFinished, io(2, 2, 50, 0, IoOutcome::Error)),
                event(5, 50, RuntimeEventKind::CacheHit, cache(10, false)),
                event(6, 60, RuntimeEventKind::CacheMiss, cache(10, false)),
                event(7, 70, RuntimeEventKind::CacheGetError, cache(10, false)),
                event(8, 80, RuntimeEventKind::CacheRefreshHit, cache(20, true)),
                event(9, 90, RuntimeEventKind::MutexAccess, io(3, 1, 1, 0, IoOutcome::Pending)),
                event(
                    10,
                    100,
                    RuntimeEventKind::CacheHit,
                    EventPayload::Runtime(RuntimeEventPayload {
                        runtime_id: RuntimeId::from_raw(1).unwrap(),
                        worker_id: None,
                        subject_id: 0,
                        related_id: 0,
                        value_0: 0,
                        value_1: 0,
                    }),
                ),
            ],
        };

        let io = IoSnapshot::from_events(&events);
        let cache = CacheSnapshot::from_events(&events);

        assert_eq!(
            (
                io.total_events,
                io.retained_events,
                io.lost_events,
                io.resources
                    .iter()
                    .map(|resource| (
                        resource.resource_id,
                        resource.reads,
                        resource.writes,
                        resource.completed_bytes,
                        resource.errors,
                        resource.operations[0].duration,
                    ))
                    .collect::<Vec<_>>(),
                cache.total_events,
                cache.retained_events,
                cache.lost_events,
                cache
                    .tiers
                    .iter()
                    .map(|tier| (tier.tier_id, tier.fallback, tier.events, tier.hits, tier.misses, tier.errors))
                    .collect::<Vec<_>>(),
            ),
            (
                10,
                5,
                1,
                vec![(1, 1, 0, 80, 0, Some(d(20))), (2, 0, 1, 0, 1, Some(d(20)))],
                10,
                4,
                1,
                vec![(10, false, 3, 1, 1, 1), (20, true, 1, 1, 0, 0)],
            )
        );
    }

    #[test]
    fn runtime_monitor_retains_only_coherent_ready_samples_across_workers() {
        let events = [
            (10, 1, 1_000, 0),
            (10, 1, 100, 1),
            (10, 2, 0, 2),
            (10, 2, 2, 2),
            (11, 1, 0, 0),
            (12, 1, 0, 2),
        ]
        .into_iter()
        .enumerate()
        .map(|(index, (task_id, worker_id, nanos, wake_flag))| RuntimeEvent {
            thread_id: ThreadId::new(worker_id),
            sequence: EventSequence::new(u64::try_from(index).unwrap()),
            timestamp: EventTimestamp::from_ticks(u64::try_from(index).unwrap()),
            kind: RuntimeEventKind::TaskPollStarted,
            payload: EventPayload::Runtime(RuntimeEventPayload {
                runtime_id: RuntimeId::from_raw(1).unwrap(),
                worker_id: Some(WorkerId::from_raw(worker_id).unwrap()),
                subject_id: task_id,
                related_id: 0,
                value_0: nanos,
                value_1: wake_flag,
            }),
            call_stack: Vec::new(),
        })
        .collect();
        let snapshot = RuntimeMonitorSnapshot::from_events(
            &Events {
                clock: EventClock::Unspecified,
                total_events: 6,
                lost_events: 0,
                recording: Policies::default(),
                threads: Vec::new(),
                events,
            },
            None,
            &[],
        );

        assert_eq!(
            snapshot
                .workers
                .iter()
                .map(|worker| {
                    (
                        worker.worker_id,
                        worker
                            .tasks
                            .iter()
                            .map(|task| {
                                (
                                    task.task_id,
                                    task.metrics.ready_samples.to_vec(),
                                    task.metrics.poll_count,
                                    task.state.as_str(),
                                )
                            })
                            .collect::<Vec<_>>(),
                    )
                })
                .collect::<Vec<_>>(),
            vec![
                (
                    Some(1),
                    vec![
                        (10, vec![d(0), d(2)], 0, "Running"),
                        (11, vec![], 0, "Running"),
                        (12, vec![d(0)], 0, "Running")
                    ]
                ),
                (Some(2), vec![(10, vec![d(0), d(2)], 0, "Running")]),
            ]
        );
    }

    #[test]
    fn runtime_ready_metrics_include_initial_activation_and_stay_with_the_execution_worker() {
        let events = [
            (10, 10, RuntimeEventKind::TaskEnqueued, None, 42, 0),
            (20, 10, RuntimeEventKind::TaskMaterialized, Some(1), 10, 9),
            (21, 10, RuntimeEventKind::TaskPollStarted, Some(1), 0, 0),
            (30, 10, RuntimeEventKind::TaskPollStarted, Some(2), 5, 2),
            (40, 10, RuntimeEventKind::TaskPollStarted, Some(2), 30, 1),
            (50, 11, RuntimeEventKind::TaskEnqueued, None, 42, 0),
            (50, 11, RuntimeEventKind::TaskMaterialized, Some(1), 0, 9),
            (51, 11, RuntimeEventKind::TaskPollStarted, Some(1), 0, 0),
            (60, 12, RuntimeEventKind::TaskPollStarted, Some(2), 0, 0),
        ]
        .into_iter()
        .enumerate()
        .map(|(sequence, (timestamp, task_id, kind, worker, value_0, value_1))| RuntimeEvent {
            thread_id: ThreadId::new(worker.unwrap_or(1)),
            sequence: EventSequence::new(u64::try_from(sequence).unwrap()),
            timestamp: EventTimestamp::from_ticks(timestamp),
            kind,
            payload: EventPayload::Runtime(RuntimeEventPayload {
                runtime_id: RuntimeId::from_raw(1).unwrap(),
                worker_id: worker.and_then(WorkerId::from_raw),
                subject_id: task_id,
                related_id: 0,
                value_0,
                value_1,
            }),
            call_stack: Vec::new(),
        })
        .collect();
        let snapshot = RuntimeMonitorSnapshot::from_events(
            &Events {
                events,
                ..Events::default()
            },
            None,
            &[],
        );
        assert_eq!(
            snapshot
                .workers
                .iter()
                .map(|worker| (
                    worker.worker_id,
                    worker.scheduling_time.samples,
                    worker.scheduling_time.mean(),
                    worker.scheduling_time.maximum,
                    worker.ready_time.samples,
                    worker.ready_time.mean(),
                    worker.ready_time.maximum,
                ))
                .collect::<Vec<_>>(),
            [
                (
                    Some(1),
                    2,
                    Some(std::time::Duration::from_nanos(5)),
                    Some(std::time::Duration::from_nanos(10)),
                    2,
                    Some(std::time::Duration::from_nanos(5)),
                    Some(std::time::Duration::from_nanos(10)),
                ),
                (
                    Some(2),
                    1,
                    Some(std::time::Duration::from_nanos(5)),
                    Some(std::time::Duration::from_nanos(5)),
                    1,
                    Some(std::time::Duration::from_nanos(5)),
                    Some(std::time::Duration::from_nanos(5)),
                )
            ]
        );
        let group = snapshot
            .asynchronous_groups
            .iter()
            .find(|group| group.worker_id == Some(1))
            .unwrap();
        assert_eq!(group.ready_samples, ds([10, 0]));
        assert_eq!(group.ready_time.mean(), Some(std::time::Duration::from_nanos(5)));
        assert_eq!(group.ready_time.maximum, Some(std::time::Duration::from_nanos(10)));
        let worker = &snapshot.workers[1];
        let migrated = worker.tasks.iter().find(|task| task.task_id == 10).unwrap();
        assert_eq!(migrated.metrics.ready_samples.as_ref(), ds([10, 5]));
        assert_eq!(migrated.metrics.wake_samples.as_ref(), ds([30]));
        let unknown = worker.tasks.iter().find(|task| task.task_id == 12).unwrap();
        assert!(unknown.metrics.ready_samples.is_empty());
    }

    #[test]
    fn runtime_workers_count_retained_park_and_unpark_events() {
        let events = [
            RuntimeEventKind::WorkerStarted,
            RuntimeEventKind::WorkerParked,
            RuntimeEventKind::WorkerUnparked,
            RuntimeEventKind::WorkerParked,
        ]
        .into_iter()
        .enumerate()
        .map(|(sequence, kind)| RuntimeEvent {
            thread_id: ThreadId::new(1),
            sequence: EventSequence::new(u64::try_from(sequence).unwrap()),
            timestamp: EventTimestamp::from_ticks(u64::try_from(sequence).unwrap()),
            kind,
            payload: EventPayload::Runtime(RuntimeEventPayload {
                runtime_id: RuntimeId::from_raw(1).unwrap(),
                worker_id: Some(WorkerId::from_raw(2).unwrap()),
                subject_id: 0,
                related_id: 0,
                value_0: u64::from(kind == RuntimeEventKind::WorkerStarted) * 2,
                value_1: u64::from(u32::MAX),
            }),
            call_stack: Vec::new(),
        })
        .collect();

        let snapshot = RuntimeMonitorSnapshot::from_events(
            &Events {
                events,
                threads: vec![ThreadLog {
                    thread_id: ThreadId::new(1),
                    name: "runtime-main".into(),
                    ..ThreadLog::default()
                }],
                ..Events::default()
            },
            None,
            &[],
        );
        assert_eq!(
            (
                snapshot.workers[0].worker_id,
                snapshot.workers[0].thread_name.as_str(),
                snapshot.workers[0].park_events,
                snapshot.workers[0].unpark_events,
            ),
            (Some(2), "runtime-main", 2, 1)
        );
    }

    #[test]
    fn runtime_monitor_poll_statistics_use_only_retained_finished_polls() {
        let events = [
            (10, 1, RuntimeEventKind::TaskPollStarted),
            (10, 2, RuntimeEventKind::TaskPollStarted),
            (10, 10, RuntimeEventKind::TaskPollFinished),
            (10, 11, RuntimeEventKind::TaskPollStarted),
            (10, 11, RuntimeEventKind::TaskPollFinished),
            (10, 13, RuntimeEventKind::TaskPollStarted),
            (10, 13, RuntimeEventKind::TaskPollFinished),
            (10, 113, RuntimeEventKind::TaskPollStarted),
            (10, 114, RuntimeEventKind::TaskPollStarted),
            (11, 120, RuntimeEventKind::TaskPollStarted),
            (12, 200, RuntimeEventKind::TaskPollFinished),
            (12, 200, RuntimeEventKind::TaskPollStarted),
            (13, 0, RuntimeEventKind::TaskPollFinished),
            (13, u64::MAX, RuntimeEventKind::TaskPollStarted),
        ]
        .into_iter()
        .enumerate()
        .map(|(index, (task_id, timestamp, kind))| RuntimeEvent {
            thread_id: ThreadId::new(1),
            sequence: EventSequence::new(u64::try_from(index).unwrap()),
            timestamp: EventTimestamp::from_ticks(timestamp),
            kind,
            payload: EventPayload::Runtime(RuntimeEventPayload {
                runtime_id: RuntimeId::from_raw(1).unwrap(),
                worker_id: Some(WorkerId::from_raw(1).unwrap()),
                subject_id: task_id,
                related_id: 0,
                value_0: if kind == RuntimeEventKind::TaskPollFinished && task_id == 10 {
                    timestamp - 8
                } else {
                    0
                },
                value_1: 0,
            }),
            call_stack: Vec::new(),
        })
        .collect();
        let snapshot = RuntimeMonitorSnapshot::from_events(
            &Events {
                clock: EventClock::Unspecified,
                total_events: 14,
                lost_events: 0,
                recording: Policies::default(),
                threads: Vec::new(),
                events,
            },
            None,
            &[],
        );

        assert_eq!(
            snapshot.workers[0]
                .tasks
                .iter()
                .map(|task| (
                    task.task_id,
                    task.metrics.median_poll,
                    task.metrics.poll_count,
                    task.metrics.maximum_poll,
                ))
                .collect::<Vec<_>>(),
            vec![
                (10, Some(d(3)), 3, Some(d(5))),
                (11, None, 0, None),
                (12, Some(d(0)), 1, Some(d(0))),
                (13, Some(d(0)), 1, Some(d(0))),
            ]
        );
    }

    #[test]
    fn runtime_monitor_summarizes_worker_and_task_retained_execution() {
        let event = |sequence, timestamp, kind, subject_id, value_0, value_1| RuntimeEvent {
            thread_id: ThreadId::new(7),
            sequence: EventSequence::new(sequence),
            timestamp: EventTimestamp::from_ticks(timestamp),
            kind,
            payload: EventPayload::Runtime(RuntimeEventPayload {
                runtime_id: RuntimeId::from_raw(1).unwrap(),
                worker_id: (kind != RuntimeEventKind::TaskSpawned).then(|| WorkerId::from_raw(2).unwrap()),
                subject_id,
                related_id: 0,
                value_0,
                value_1,
            }),
            call_stack: Vec::new(),
        };
        let events = vec![
            event(1, 50, RuntimeEventKind::TaskSpawned, 10, 42, 0),
            event(2, 100, RuntimeEventKind::TaskPollStarted, 10, 30, 2),
            event(3, 300, RuntimeEventKind::TaskPollFinished, 10, 200, 0),
            event(4, 500, RuntimeEventKind::TaskPollStarted, 10, 80, 2),
            event(5, 900, RuntimeEventKind::TaskPollFinished, 10, 400, 0),
        ];

        let snapshot = RuntimeMonitorSnapshot::from_events(
            &Events {
                clock: EventClock::Unspecified,
                total_events: 5,
                lost_events: 0,
                recording: Policies::default(),
                threads: Vec::new(),
                events,
            },
            None,
            &[],
        );
        let worker = &snapshot.workers[0];
        let task = &worker.tasks[0];

        assert_eq!(
            (
                snapshot.total_events,
                snapshot.retained_events,
                snapshot.lost_events,
                task.state.as_str(),
            ),
            (5, 5, 0, "Waiting")
        );
        assert_eq!(
            (
                worker.worker_id,
                worker.metrics.poll_count,
                worker.metrics.median_poll,
                worker.metrics.maximum_poll,
                worker.observed_tasks,
                task.task_id,
                task.type_descriptor_id,
                task.metrics.poll_count,
                task.metrics.median_poll,
                task.metrics.maximum_poll,
            ),
            (
                Some(2),
                2,
                Some(d(300)),
                Some(d(400)),
                1,
                10,
                Some(42),
                2,
                Some(d(300)),
                Some(d(400)),
            )
        );
        assert_eq!(
            (
                task.metrics.polls.as_slice(),
                task.metrics.ready_samples.as_ref(),
                task.activity.running_for,
                task.activity.ready_for,
            ),
            (
                &[Interval { start: 100, end: 300 }, Interval { start: 500, end: 900 }][..],
                &ds([30, 80])[..],
                None,
                None
            )
        );
    }

    #[test]
    fn runtime_monitor_groups_async_and_blocking_tasks_by_descriptor() {
        let event = |sequence, timestamp, kind, worker_id: Option<u64>, task_id, value_0, value_1| RuntimeEvent {
            thread_id: ThreadId::new(worker_id.unwrap_or(1)),
            sequence: EventSequence::new(sequence),
            timestamp: EventTimestamp::from_ticks(timestamp),
            kind,
            payload: EventPayload::Runtime(RuntimeEventPayload {
                runtime_id: RuntimeId::from_raw(1).unwrap(),
                worker_id: worker_id.and_then(WorkerId::from_raw),
                subject_id: task_id,
                related_id: 0,
                value_0,
                value_1,
            }),
            call_stack: Vec::new(),
        };
        let events = vec![
            event(1, 1, RuntimeEventKind::WorkerStarted, Some(4), 4, 2, u64::from(u32::MAX)),
            event(2, 10, RuntimeEventKind::TaskSpawned, None, 10, 42, 9),
            event(3, 20, RuntimeEventKind::TaskPollStarted, Some(2), 10, 0, 0),
            event(4, 50, RuntimeEventKind::TaskPollFinished, Some(2), 10, 30, 1),
            event(5, 60, RuntimeEventKind::TaskSpawned, None, 11, 42, 9),
            event(6, 70, RuntimeEventKind::TaskPollStarted, Some(3), 11, 0, 0),
            event(7, 120, RuntimeEventKind::TaskPollFinished, Some(3), 11, 50, 2),
            event(8, 130, RuntimeEventKind::TaskEnqueued, None, 20, 77, 2),
            event(9, 210, RuntimeEventKind::TaskMaterialized, Some(4), 20, 80, 17),
            event(10, 410, RuntimeEventKind::TaskCompleted, Some(4), 20, 200, 0),
            event(11, 420, RuntimeEventKind::TaskEnqueued, None, 21, 77, 3),
            event(12, 520, RuntimeEventKind::TaskMaterialized, Some(4), 21, 100, 17),
            event(13, 570, RuntimeEventKind::TaskCanceled, Some(4), 21, 50, 0),
            event(14, 580, RuntimeEventKind::TaskEnqueued, None, 30, 88, 4),
        ];
        let snapshot = RuntimeMonitorSnapshot::from_events(
            &Events {
                events,
                ..Events::default()
            },
            None,
            &[],
        );

        assert_eq!(snapshot.asynchronous_groups.len(), 2);
        assert_eq!(
            snapshot
                .asynchronous_groups
                .iter()
                .map(|group| {
                    (
                        group.runtime_id,
                        group.worker_id,
                        group.type_descriptor_id,
                        group.body_size_bytes,
                        group.outcomes.tasks,
                        group.polls,
                        group.poll_time.total,
                    )
                })
                .collect::<Vec<_>>(),
            [
                (1, Some(2), Some(42), Some(8), 1, 1, std::time::Duration::from_nanos(30)),
                (1, Some(3), Some(42), Some(8), 1, 1, std::time::Duration::from_nanos(50)),
            ]
        );
        assert_eq!(
            snapshot.blocking_groups,
            vec![BlockingTaskGroupSummary {
                runtime_id: 1,
                worker_id: Some(4),
                type_descriptor_id: Some(77),
                spawned_at: None,
                body_size_bytes: Some(16),
                outcomes: TaskOutcomeSummary {
                    tasks: 2,
                    completed: 1,
                    canceled: 1,
                    workers: 1,
                    ..TaskOutcomeSummary::default()
                },
                executions: 2,
                queue_time: DurationSummary {
                    samples: 2,
                    total: std::time::Duration::from_nanos(180),
                    maximum: Some(std::time::Duration::from_nanos(100)),
                },
                execution_time: DurationSummary {
                    samples: 2,
                    total: std::time::Duration::from_nanos(250),
                    maximum: Some(std::time::Duration::from_nanos(200)),
                },
                queue_samples: ds([80, 100]).into(),
                execution_samples: ds([200, 50]).into(),
            }]
        );
        assert_eq!(snapshot.unclassified_tasks, 1);
    }

    #[test]
    fn runtime_monitor_uses_model_state_for_out_of_order_cross_thread_events() {
        let event = |sequence, timestamp, kind, value_0, value_1| RuntimeEvent {
            thread_id: ThreadId::new(sequence),
            sequence: EventSequence::new(sequence),
            timestamp: EventTimestamp::from_ticks(timestamp),
            kind,
            payload: EventPayload::Runtime(RuntimeEventPayload {
                runtime_id: RuntimeId::from_raw(1).unwrap(),
                worker_id: Some(WorkerId::from_raw(2).unwrap()),
                subject_id: 50,
                related_id: 0,
                value_0,
                value_1,
            }),
            call_stack: Vec::new(),
        };
        let snapshot = RuntimeMonitorSnapshot::from_events(
            &Events {
                events: vec![
                    event(5, 300, RuntimeEventKind::TaskPollFinished, 50, 1),
                    event(2, 100, RuntimeEventKind::TaskPollStarted, 0, 0),
                    event(4, 250, RuntimeEventKind::TaskPollStarted, 0, 0),
                    event(3, 200, RuntimeEventKind::TaskPollFinished, 100, 0),
                    event(1, 10, RuntimeEventKind::TaskSpawned, 99, 1),
                ],
                ..Events::default()
            },
            None,
            &[],
        );

        assert_eq!(snapshot.workers[0].tasks[0].state, "Completed");
        assert_eq!(snapshot.asynchronous_groups[0].polls, 2);
        assert_eq!(snapshot.asynchronous_groups[0].outcomes.completed, 1);
    }

    #[test]
    fn runtime_monitor_reports_ready_to_poll_as_scheduling_delay() {
        let event = |sequence, timestamp, kind, worker_id: Option<u64>| RuntimeEvent {
            thread_id: ThreadId::new(worker_id.unwrap_or(3)),
            sequence: EventSequence::new(sequence),
            timestamp: EventTimestamp::from_ticks(timestamp),
            kind,
            payload: EventPayload::Runtime(RuntimeEventPayload {
                runtime_id: RuntimeId::from_raw(1).unwrap(),
                worker_id: worker_id.and_then(WorkerId::from_raw),
                subject_id: 50,
                related_id: 99,
                value_0: 0,
                value_1: 0,
            }),
            call_stack: Vec::new(),
        };
        let snapshot = RuntimeMonitorSnapshot::from_events(
            &Events {
                events: vec![
                    event(1, 100, RuntimeEventKind::TaskReady, None),
                    event(2, 140, RuntimeEventKind::TaskPollStarted, Some(2)),
                    event(3, 150, RuntimeEventKind::TaskPollFinished, Some(2)),
                ],
                ..Events::default()
            },
            None,
            &[],
        );

        let worker = &snapshot.workers[0];
        assert_eq!(worker.scheduling_time.mean(), Some(std::time::Duration::from_nanos(40)));
        assert_eq!(worker.scheduling_samples, ds([40]));
        assert_eq!(worker.tasks[0].metrics.ready_samples.as_ref(), &ds([40]));
        assert_eq!(worker.tasks[0].metrics.poll_executions[0].scheduling_delay, Some(d(40)));
        assert_eq!(snapshot.asynchronous_groups[0].ready_samples, ds([40]));
    }

    #[test]
    fn runtime_poll_metrics_stay_with_the_executing_worker_after_migration() {
        let events = [
            (1, 1, 100, RuntimeEventKind::TaskPollFinished, 20),
            (1, 2, 200, RuntimeEventKind::TaskPollFinished, 80),
            (1, 99, 210, RuntimeEventKind::TaskReady, 0),
            (2, 1, 220, RuntimeEventKind::TaskPollFinished, 10),
        ]
        .into_iter()
        .enumerate()
        .map(|(sequence, (runtime_id, worker_id, timestamp, kind, duration))| RuntimeEvent {
            thread_id: ThreadId::new(worker_id),
            sequence: EventSequence::new(u64::try_from(sequence).unwrap()),
            timestamp: EventTimestamp::from_ticks(timestamp),
            kind,
            payload: EventPayload::Runtime(RuntimeEventPayload {
                runtime_id: RuntimeId::from_raw(runtime_id).unwrap(),
                worker_id: Some(WorkerId::from_raw(worker_id).unwrap()),
                subject_id: 10,
                related_id: 0,
                value_0: duration,
                value_1: 0,
            }),
            call_stack: Vec::new(),
        })
        .collect();
        let snapshot = RuntimeMonitorSnapshot::from_events(
            &Events {
                events,
                ..Events::default()
            },
            None,
            &[],
        );
        assert_eq!(
            snapshot
                .workers
                .iter()
                .map(|worker| {
                    let task = &worker.tasks[0];
                    (
                        worker.runtime_id,
                        worker.worker_id,
                        worker.observed_tasks,
                        worker.metrics.poll_count,
                        task.metrics.poll_count,
                        task.metrics.median_poll,
                        task.metrics.maximum_poll,
                        task.worker_ids.clone(),
                    )
                })
                .collect::<Vec<_>>(),
            [
                (1, Some(1), 1, 1, 1, Some(d(20)), Some(d(20)), vec![1, 2]),
                (1, Some(2), 1, 1, 1, Some(d(80)), Some(d(80)), vec![1, 2]),
                (2, Some(1), 1, 1, 1, Some(d(10)), Some(d(10)), vec![1]),
            ]
        );
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "the lifetime-source fixture keeps worker, task, and retained-event metrics together"
    )]
    fn thread_snapshot_links_cross_thread_object_activity() {
        let event = |thread, sequence, object, kind, address| RuntimeEvent {
            thread_id: ThreadId::new(thread),
            sequence: EventSequence::new(sequence),
            timestamp: EventTimestamp::from_ticks(sequence),
            kind,
            payload: EventPayload::Object(ObjectId::new(object)),
            call_stack: vec![RuntimeAddress::new(address)],
        };
        let decoded = seismograph::snapshot::DecodedSnapshot {
            symbols: Vec::new(),
            capture_duration_nanos: 0,
            events: Events {
                clock: EventClock::ProcessMonotonic,
                total_events: 8,
                lost_events: 0,
                recording: Policies::default(),
                threads: vec![
                    ThreadLog {
                        thread_id: ThreadId::new(1),
                        total_events: 2,
                        lost_events: 0,
                        name: "producer".into(),
                    },
                    ThreadLog {
                        thread_id: ThreadId::new(2),
                        total_events: 2,
                        lost_events: 0,
                        name: "consumer".into(),
                    },
                    ThreadLog {
                        thread_id: ThreadId::new(3),
                        total_events: 2,
                        lost_events: 0,
                        name: "waiter".into(),
                    },
                ],
                events: vec![
                    event(1, 1, 100, RuntimeEventKind::Allocation, 0x1000),
                    event(2, 1, 100, RuntimeEventKind::Deallocation, 0x2000),
                    event(3, 1, 200, RuntimeEventKind::MutexContention, 0x3000),
                    event(2, 2, 200, RuntimeEventKind::MutexAccess, 0x4000),
                    event(1, 2, 300, RuntimeEventKind::ArcClone, 0x5000),
                    event(3, 2, 300, RuntimeEventKind::ArcDeref, 0x6000),
                    event(1, 3, 101, RuntimeEventKind::Allocation, 0x1000),
                    event(2, 3, 101, RuntimeEventKind::Deallocation, 0x2000),
                ],
            },
            sources: Vec::new(),
        };
        let addresses = vec![
            AddressLookup::from_fields(AddressLookupFields {
                address: 0x1000,
                symbol: Some("app::allocate".into()),
                filename: Some("producer.rs".into()),
                line: Some(10),
                column: None,
            }),
            AddressLookup::from_fields(AddressLookupFields {
                address: 0x2000,
                symbol: Some("app::free".into()),
                filename: Some("consumer.rs".into()),
                line: Some(20),
                column: None,
            }),
        ];

        let snapshot = ThreadSnapshot::from_events(&decoded.events, &addresses);
        let operation = |thread: usize, kind| {
            snapshot.threads[thread]
                .operations
                .iter()
                .find(|operation| operation.kind == kind)
                .unwrap()
                .participants
                .iter()
                .find(|participant| participant.thread_id != snapshot.threads[thread].thread_id)
                .unwrap()
        };
        let allocation = operation(0, ThreadOperationKind::Allocation);
        let contention = operation(2, ThreadOperationKind::MutexContention);
        let arc = operation(0, ThreadOperationKind::ArcClone);
        let allocated_object = allocation.objects.iter().find(|object| object.object_id == 100).unwrap();

        assert_eq!(
            (
                snapshot.threads.iter().map(|thread| thread.thread_id).collect::<Vec<_>>(),
                (
                    allocation.thread_id,
                    allocated_object.object_id,
                    allocated_object.selected_events,
                    allocated_object.related_events,
                ),
                allocated_object
                    .selected_stack()
                    .unwrap()
                    .stack(AllocationStackFilter::Application)
                    .to_vec(),
                allocated_object
                    .related_stack()
                    .unwrap()
                    .stack(AllocationStackFilter::Application)
                    .to_vec(),
                allocated_object.selected_stack().unwrap().count,
                (contention.thread_id, contention.objects[0].object_id),
                (arc.thread_id, arc.objects[0].object_id),
            ),
            (
                vec![1, 2, 3],
                (2, 100, 1, 1),
                vec!["app::allocate (producer.rs:10)".to_owned()],
                vec!["app::free (consumer.rs:20)".to_owned()],
                1,
                (2, 200),
                (3, 300),
            )
        );
    }
}
