// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Private Postcard models. Array fields have fixed cardinality.

use serde::{Deserialize, Serialize};

use crate::codec::error;
use crate::snapshot::Header;
use crate::{Error, ErrorKind, mimalloc, native};

#[derive(Deserialize, Serialize)]
pub(super) struct WireHeader {
    counters: [u64; 4],
    owners_complete: bool,
    publication_enabled: bool,
    pub(super) retained_owners: u32,
}

impl WireHeader {
    pub(super) fn new(header: &Header, count: usize) -> Result<Self, Error> {
        Ok(Self {
            counters: [header.captured_nanos, header.session_id, header.round, header.owner_count],
            owners_complete: header.owners_complete,
            publication_enabled: header.publication_enabled,
            retained_owners: u32::try_from(count).map_err(|_overflow| error(ErrorKind::LengthOverflow))?,
        })
    }
}

impl From<WireHeader> for Header {
    fn from(value: WireHeader) -> Self {
        let [captured_nanos, session_id, round, owner_count] = value.counters;
        Self {
            captured_nanos,
            session_id,
            round,
            owner_count,
            owners_complete: value.owners_complete,
            publication_enabled: value.publication_enabled,
        }
    }
}

#[derive(Clone, Copy, Deserialize, Serialize)]
struct Ranges {
    #[serde(with = "fixed_array")]
    counts: [u64; native::RANGE_COUNT],
    complete: bool,
}

impl From<native::Ranges> for Ranges {
    fn from(value: native::Ranges) -> Self {
        Self {
            counts: value.counts,
            complete: value.complete,
        }
    }
}

impl From<Ranges> for native::Ranges {
    fn from(value: Ranges) -> Self {
        Self {
            counts: value.counts,
            complete: value.complete,
        }
    }
}

#[derive(Deserialize, Serialize)]
pub(super) struct NativeGlobal {
    counters: [u64; 4],
    ranges: Ranges,
}

impl From<&native::GlobalState> for NativeGlobal {
    fn from(value: &native::GlobalState) -> Self {
        Self {
            counters: [
                value.reserved_bytes,
                value.pagemap_reserved_bytes,
                value.local_limit_bytes,
                value.global_refill_bytes,
            ],
            ranges: value.ranges.into(),
        }
    }
}

impl From<NativeGlobal> for native::GlobalState {
    fn from(value: NativeGlobal) -> Self {
        let [reserved_bytes, pagemap_reserved_bytes, local_limit_bytes, global_refill_bytes] = value.counters;
        Self {
            reserved_bytes,
            pagemap_reserved_bytes,
            local_limit_bytes,
            global_refill_bytes,
            ranges: value.ranges.into(),
        }
    }
}

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
struct NativeClass {
    counters: [u64; 6],
    fast_nonempty: bool,
}

impl From<native::ClassState> for NativeClass {
    fn from(value: native::ClassState) -> Self {
        Self {
            counters: [
                value.object_bytes,
                value.slab_bytes,
                value.capacity,
                value.available_slabs,
                value.empty_slabs,
                value.observed_slabs,
            ],
            fast_nonempty: value.fast_nonempty,
        }
    }
}

impl From<NativeClass> for native::ClassState {
    fn from(value: NativeClass) -> Self {
        let [object_bytes, slab_bytes, capacity, available_slabs, empty_slabs, observed_slabs] = value.counters;
        Self {
            object_bytes,
            slab_bytes,
            capacity,
            available_slabs,
            empty_slabs,
            observed_slabs,
            fast_nonempty: value.fast_nonempty,
        }
    }
}

#[derive(Deserialize, Serialize)]
struct NativeObservation {
    counters: [u64; 5],
    slabs_complete: bool,
    #[serde(with = "fixed_array")]
    classes: [NativeClass; native::CLASS_COUNT],
    large: Ranges,
    local: [Ranges; 2],
    requested_bytes: u64,
    remote: [u64; 9],
    remote_complete: bool,
}

impl From<native::Observation> for NativeObservation {
    fn from(value: native::Observation) -> Self {
        Self {
            counters: [
                value.generation,
                value.session_id,
                value.round,
                value.thread_id,
                value.captured_nanos,
            ],
            slabs_complete: value.slabs_complete,
            classes: value.classes.map(Into::into),
            large: value.large.into(),
            local: [value.local.ranges.into(), value.local.metadata.into()],
            requested_bytes: value.local.requested_bytes,
            remote: [
                value.remote.open_rings,
                value.remote.open_objects,
                value.remote.outgoing_lists,
                value.remote.messages,
                value.remote.message_objects,
                value.remote.message_bytes,
                value.remote.budget_remaining,
                value.remote.incoming_front,
                value.remote.incoming_back,
            ],
            remote_complete: value.remote.complete,
        }
    }
}

impl From<NativeObservation> for native::Observation {
    fn from(value: NativeObservation) -> Self {
        let [generation, session_id, round, thread_id, captured_nanos] = value.counters;
        let [ranges, metadata] = value.local;
        let [
            open_rings,
            open_objects,
            outgoing_lists,
            messages,
            message_objects,
            message_bytes,
            budget_remaining,
            incoming_front,
            incoming_back,
        ] = value.remote;
        Self {
            generation,
            session_id,
            round,
            thread_id,
            captured_nanos,
            slabs_complete: value.slabs_complete,
            classes: value.classes.map(Into::into),
            large: value.large.into(),
            local: native::LocalState {
                ranges: ranges.into(),
                metadata: metadata.into(),
                requested_bytes: value.requested_bytes,
            },
            remote: native::RemoteState {
                open_rings,
                open_objects,
                outgoing_lists,
                messages,
                message_objects,
                message_bytes,
                budget_remaining,
                incoming_front,
                incoming_back,
                complete: value.remote_complete,
            },
        }
    }
}

#[derive(Deserialize, Serialize)]
pub(super) struct NativeOwner {
    id: u64,
    generation: u64,
    leased: bool,
    source: u8,
    observation: Option<NativeObservation>,
}

impl From<&native::Owner> for NativeOwner {
    fn from(value: &native::Owner) -> Self {
        Self {
            id: value.id,
            generation: value.generation,
            leased: value.leased,
            source: match value.source {
                native::ObservationSource::Unobserved => 0,
                native::ObservationSource::Published => 1,
                native::ObservationSource::IdleInspection => 2,
                native::ObservationSource::Busy => 3,
                native::ObservationSource::Unavailable => 4,
            },
            observation: value.observation.map(Into::into),
        }
    }
}

impl TryFrom<NativeOwner> for native::Owner {
    type Error = Error;

    fn try_from(value: NativeOwner) -> Result<Self, Error> {
        let source = match value.source {
            0 => native::ObservationSource::Unobserved,
            1 => native::ObservationSource::Published,
            2 => native::ObservationSource::IdleInspection,
            3 => native::ObservationSource::Busy,
            4 => native::ObservationSource::Unavailable,
            _ => return Err(error(ErrorKind::Malformed)),
        };
        Ok(Self {
            id: value.id,
            generation: value.generation,
            leased: value.leased,
            source,
            observation: value.observation.map(Into::into),
        })
    }
}

#[derive(Deserialize, Serialize)]
pub(super) struct MimallocGlobal {
    counters: [u64; 9],
    #[serde(with = "fixed_array")]
    abandoned_pages: [u64; mimalloc::CLASS_COUNT],
    arenas_complete: bool,
}

impl From<&mimalloc::GlobalState> for MimallocGlobal {
    fn from(value: &mimalloc::GlobalState) -> Self {
        Self {
            counters: [
                value.arena_count,
                value.reserved_bytes,
                value.committed_bytes,
                value.free_slices,
                value.pending_purge_slices,
                value.metadata_bytes,
                value.os_allocations,
                value.os_reserved_bytes,
                value.os_committed_bytes,
            ],
            abandoned_pages: value.abandoned_pages,
            arenas_complete: value.arenas_complete,
        }
    }
}

impl From<MimallocGlobal> for mimalloc::GlobalState {
    fn from(value: MimallocGlobal) -> Self {
        let [
            arena_count,
            reserved_bytes,
            committed_bytes,
            free_slices,
            pending_purge_slices,
            metadata_bytes,
            os_allocations,
            os_reserved_bytes,
            os_committed_bytes,
        ] = value.counters;
        Self {
            arena_count,
            reserved_bytes,
            committed_bytes,
            free_slices,
            pending_purge_slices,
            metadata_bytes,
            os_allocations,
            os_reserved_bytes,
            os_committed_bytes,
            abandoned_pages: value.abandoned_pages,
            arenas_complete: value.arenas_complete,
        }
    }
}

#[derive(Deserialize, Serialize)]
struct MimallocObservation {
    counters: [u64; 4],
    pages_complete: bool,
    free_lists_complete: bool,
    #[serde(with = "fixed_array")]
    classes: [[u64; 10]; mimalloc::CLASS_COUNT],
}

impl From<mimalloc::Observation> for MimallocObservation {
    fn from(value: mimalloc::Observation) -> Self {
        Self {
            counters: [value.session_id, value.round, value.thread_id, value.captured_nanos],
            pages_complete: value.pages_complete,
            free_lists_complete: value.free_lists_complete,
            classes: value.classes.map(|class| {
                [
                    class.block_bytes,
                    class.page_bytes,
                    class.queued_pages,
                    class.observed_pages,
                    class.reserved_blocks,
                    class.capacity_blocks,
                    class.used_blocks,
                    class.free_blocks,
                    class.local_free_blocks,
                    class.retired_pages,
                ]
            }),
        }
    }
}

impl From<MimallocObservation> for mimalloc::Observation {
    fn from(value: MimallocObservation) -> Self {
        let [session_id, round, thread_id, captured_nanos] = value.counters;
        Self {
            session_id,
            round,
            thread_id,
            captured_nanos,
            pages_complete: value.pages_complete,
            free_lists_complete: value.free_lists_complete,
            classes: value.classes.map(
                |[
                    block_bytes,
                    page_bytes,
                    queued_pages,
                    observed_pages,
                    reserved_blocks,
                    capacity_blocks,
                    used_blocks,
                    free_blocks,
                    local_free_blocks,
                    retired_pages,
                ]| mimalloc::ClassState {
                    block_bytes,
                    page_bytes,
                    queued_pages,
                    observed_pages,
                    reserved_blocks,
                    capacity_blocks,
                    used_blocks,
                    free_blocks,
                    local_free_blocks,
                    retired_pages,
                },
            ),
        }
    }
}

#[derive(Deserialize, Serialize)]
pub(super) struct MimallocOwner {
    id: u64,
    active: bool,
    source: u8,
    observation: Option<MimallocObservation>,
}

impl From<&mimalloc::Owner> for MimallocOwner {
    fn from(value: &mimalloc::Owner) -> Self {
        Self {
            id: value.id,
            active: value.active,
            source: match value.source {
                mimalloc::ObservationSource::Unobserved => 0,
                mimalloc::ObservationSource::Published => 1,
                mimalloc::ObservationSource::Busy => 2,
                mimalloc::ObservationSource::Unavailable => 3,
            },
            observation: value.observation.map(Into::into),
        }
    }
}

impl TryFrom<MimallocOwner> for mimalloc::Owner {
    type Error = Error;

    fn try_from(value: MimallocOwner) -> Result<Self, Error> {
        let source = match value.source {
            0 => mimalloc::ObservationSource::Unobserved,
            1 => mimalloc::ObservationSource::Published,
            2 => mimalloc::ObservationSource::Busy,
            3 => mimalloc::ObservationSource::Unavailable,
            _ => return Err(error(ErrorKind::Malformed)),
        };
        Ok(Self {
            id: value.id,
            active: value.active,
            source,
            observation: value.observation.map(Into::into),
        })
    }
}

mod fixed_array {
    use std::fmt;
    use std::marker::PhantomData;

    use serde::de::{SeqAccess, Visitor};
    use serde::ser::SerializeTuple;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub(super) fn serialize<S, T, const N: usize>(values: &[T; N], serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
        T: Serialize,
    {
        let mut tuple = serializer.serialize_tuple(N)?;
        for value in values {
            tuple.serialize_element(value)?;
        }
        tuple.end()
    }

    pub(super) fn deserialize<'de, D, T, const N: usize>(deserializer: D) -> Result<[T; N], D::Error>
    where
        D: Deserializer<'de>,
        T: Copy + Default + Deserialize<'de>,
    {
        struct ArrayVisitor<T, const N: usize>(PhantomData<T>);

        impl<'de, T: Copy + Default + Deserialize<'de>, const N: usize> Visitor<'de> for ArrayVisitor<T, N> {
            type Value = [T; N];

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(formatter, "an array with {N} entries")
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut sequence: A) -> Result<Self::Value, A::Error> {
                let mut values = [T::default(); N];
                for (index, value) in values.iter_mut().enumerate() {
                    *value = sequence
                        .next_element()?
                        .ok_or_else(|| serde::de::Error::invalid_length(index, &self))?;
                }
                Ok(values)
            }
        }

        deserializer.deserialize_tuple(N, ArrayVisitor(PhantomData))
    }
}
