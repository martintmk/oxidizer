// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

use std::collections::HashSet;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde::ser::SerializeTuple;

use super::wire::{MimallocGlobal, MimallocOwner, NativeGlobal, NativeOwner, WireHeader};
use crate::codec::{error, validate_count, validate_owners};
use crate::mimalloc::{GlobalState, ObservationSource, Owner};
use crate::snapshot::{BackendState, Header, SCHEMA_VERSION, Snapshot};
use crate::{Error, ErrorKind, native};

const MAGIC: &[u8; 8] = b"RALLOCV4";
const HEADER_LEN: usize = 12;
const SNMALLOC: u8 = 1;
const MIMALLOC: u8 = 2;

#[derive(Serialize)]
struct NativePayload<'a> {
    header: WireHeader,
    global: NativeGlobal,
    owners: NativeOwners<'a>,
}

struct NativeOwners<'a>(&'a [native::Owner]);

impl Serialize for NativeOwners<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut tuple = serializer.serialize_tuple(self.0.len())?;
        for owner in self.0 {
            tuple.serialize_element(&NativeOwner::from(owner))?;
        }
        tuple.end()
    }
}

#[derive(Serialize)]
struct MimallocPayload<'a> {
    header: WireHeader,
    global: MimallocGlobal,
    owners: MimallocOwners<'a>,
}

struct MimallocOwners<'a>(&'a [Owner]);

impl Serialize for MimallocOwners<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut tuple = serializer.serialize_tuple(self.0.len())?;
        for owner in self.0 {
            tuple.serialize_element(&MimallocOwner::from(owner))?;
        }
        tuple.end()
    }
}

/// Returns the exact output length without allocating.
///
/// # Errors
/// Rejects invalid inventory metadata and excessive counts.
pub fn encoded_len(snapshot: &Snapshot) -> Result<usize, Error> {
    match &snapshot.backend {
        BackendState::Snmalloc(state) => encoded_len_snmalloc(&snapshot.header, &state.global, &state.owners),
        BackendState::Mimalloc(state) => encoded_len_mimalloc(&snapshot.header, &state.global, &state.owners),
    }
}

/// Encodes either backend into an exactly sized output without allocating.
///
/// # Errors
/// Rejects invalid state and an incorrect output length.
pub fn encode(snapshot: &Snapshot, output: &mut [u8]) -> Result<(), Error> {
    match &snapshot.backend {
        BackendState::Snmalloc(state) => encode_snmalloc(&snapshot.header, &state.global, &state.owners, output),
        BackendState::Mimalloc(state) => encode_mimalloc(&snapshot.header, &state.global, &state.owners, output),
    }
}

fn native_payload<'a>(header: &Header, global: &native::GlobalState, owners: &'a [native::Owner]) -> Result<NativePayload<'a>, Error> {
    validate_owners(header, owners, |owner| owner.id, crate::codec::validate_owner)?;
    Ok(NativePayload {
        header: WireHeader::new(header, owners.len())?,
        global: NativeGlobal::from(global),
        owners: NativeOwners(owners),
    })
}

fn mimalloc_payload<'a>(header: &Header, global: &GlobalState, owners: &'a [Owner]) -> Result<MimallocPayload<'a>, Error> {
    validate_owners(header, owners, |owner| owner.id, validate_mimalloc_owner)?;
    Ok(MimallocPayload {
        header: WireHeader::new(header, owners.len())?,
        global: MimallocGlobal::from(global),
        owners: MimallocOwners(owners),
    })
}

fn payload_len(payload: &impl Serialize) -> Result<usize, Error> {
    postcard::experimental::serialized_size(payload)
        .map_err(|_error| error(ErrorKind::LengthOverflow))?
        .checked_add(HEADER_LEN)
        .ok_or(error(ErrorKind::LengthOverflow))
}

fn encode_payload(payload: &impl Serialize, tag: u8, output: &mut [u8]) -> Result<(), Error> {
    if output.len() != payload_len(payload)? {
        return Err(error(ErrorKind::LengthMismatch));
    }
    output[..8].copy_from_slice(MAGIC);
    output[8..10].copy_from_slice(&SCHEMA_VERSION.to_le_bytes());
    output[10..HEADER_LEN].copy_from_slice(&[tag, 0]);
    postcard::to_slice(payload, &mut output[HEADER_LEN..]).map_err(postcard_error)?;
    Ok(())
}

/// Sizes a snmalloc payload from borrowed owner rows without allocating.
///
/// # Errors
/// Rejects invalid inventory metadata and excessive counts.
pub fn encoded_len_snmalloc(header: &Header, global: &native::GlobalState, owners: &[native::Owner]) -> Result<usize, Error> {
    payload_len(&native_payload(header, global, owners)?)
}

/// Encodes borrowed snmalloc state without allocating.
///
/// # Errors
/// Rejects invalid inventory metadata and an incorrect output length.
pub fn encode_snmalloc(header: &Header, global: &native::GlobalState, owners: &[native::Owner], output: &mut [u8]) -> Result<(), Error> {
    encode_payload(&native_payload(header, global, owners)?, SNMALLOC, output)
}

fn validate_mimalloc_owner(owner: &Owner) -> Result<(), Error> {
    match (owner.source, &owner.observation) {
        (ObservationSource::Published, None) | (ObservationSource::Unobserved | ObservationSource::Unavailable, Some(_)) => {
            return Err(error(ErrorKind::Malformed));
        }
        _ => {}
    }
    if let Some(observation) = &owner.observation {
        for class in &observation.classes {
            if class.observed_pages > class.queued_pages
                || class.retired_pages > class.observed_pages
                || class.used_blocks > class.capacity_blocks
                || class.capacity_blocks > class.reserved_blocks
                || class.free_blocks > class.capacity_blocks - class.used_blocks
                || class.local_free_blocks > class.capacity_blocks - class.used_blocks - class.free_blocks
            {
                return Err(error(ErrorKind::Malformed));
            }
        }
    }
    Ok(())
}

/// Sizes mimalloc state from borrowed rows without allocating.
///
/// # Errors
/// Rejects invalid inventories and excessive payload sizes.
pub fn encoded_len_mimalloc(header: &Header, global: &GlobalState, owners: &[Owner]) -> Result<usize, Error> {
    payload_len(&mimalloc_payload(header, global, owners)?)
}

/// Encodes borrowed mimalloc state without allocating.
///
/// # Errors
/// Rejects invalid state and an incorrect output length.
pub fn encode_mimalloc(header: &Header, global: &GlobalState, owners: &[Owner], output: &mut [u8]) -> Result<(), Error> {
    encode_payload(&mimalloc_payload(header, global, owners)?, MIMALLOC, output)
}

fn postcard_error(source: postcard::Error) -> Error {
    error(match source {
        postcard::Error::DeserializeUnexpectedEnd => ErrorKind::Truncated,
        postcard::Error::SerializeBufferFull => ErrorKind::LengthMismatch,
        _ => ErrorKind::Malformed,
    })
}

fn take<T: DeserializeOwned>(input: &mut &[u8]) -> Result<T, Error> {
    let (value, remaining) = postcard::take_from_bytes(input).map_err(postcard_error)?;
    *input = remaining;
    Ok(value)
}

fn read_owners<W, T>(
    input: &mut &[u8],
    count: usize,
    minimum_len: usize,
    id: impl Fn(&T) -> u64,
    validate_owner: impl Fn(&T) -> Result<(), Error>,
) -> Result<Vec<T>, Error>
where
    W: DeserializeOwned,
    T: TryFrom<W, Error = Error>,
{
    if count > input.len() / minimum_len {
        return Err(error(ErrorKind::Truncated));
    }
    let mut owners = Vec::new();
    let mut ids = HashSet::new();
    for _ in 0..count {
        let owner = T::try_from(take::<W>(input)?)?;
        validate_owner(&owner)?;
        let id = id(&owner);
        if id == 0 || !ids.insert(id) {
            return Err(error(ErrorKind::DuplicateOwner));
        }
        owners.push(owner);
    }
    Ok(owners)
}

/// Decodes the current allocator schema for either backend.
///
/// # Errors
/// Rejects unsupported tags, malformed fields, truncated or trailing bytes,
/// duplicate owner IDs, and forged counts before allocating owner storage.
pub fn decode(input: &[u8]) -> Result<Snapshot, Error> {
    decode_payload(input, None)
}

pub(crate) fn decode_snmalloc(input: &[u8]) -> Result<native::Snapshot, Error> {
    let snapshot = decode_payload(input, Some(SNMALLOC))?;
    match snapshot.backend {
        BackendState::Snmalloc(state) => Ok((snapshot.header, state).into()),
        BackendState::Mimalloc(_) => unreachable!("decode_payload checked the snmalloc backend tag before reading state"),
    }
}

fn decode_payload(input: &[u8], expected_backend: Option<u8>) -> Result<Snapshot, Error> {
    let framing = input.get(..HEADER_LEN).ok_or(error(ErrorKind::Truncated))?;
    if framing[..8] != MAGIC[..] {
        return Err(error(ErrorKind::InvalidMagic));
    }
    let schema = u16::from_le_bytes([framing[8], framing[9]]);
    if schema != SCHEMA_VERSION {
        return Err(error(ErrorKind::UnsupportedSchema(schema)));
    }
    if framing[11] != 0 {
        return Err(error(ErrorKind::Malformed));
    }
    let tag = framing[10];
    if expected_backend.is_some_and(|expected| tag != expected) {
        return Err(error(ErrorKind::Malformed));
    }
    if !matches!(tag, SNMALLOC | MIMALLOC) {
        return Err(error(ErrorKind::UnsupportedBackend(tag)));
    }
    let mut remaining = &input[HEADER_LEN..];
    let wire_header = take::<WireHeader>(&mut remaining)?;
    let count = wire_header.retained_owners as usize;
    let header = Header::from(wire_header);
    validate_count(&header, count)?;
    let backend = if tag == SNMALLOC {
        let global = native::GlobalState::from(take::<NativeGlobal>(&mut remaining)?);
        let owners = read_owners::<NativeOwner, native::Owner>(&mut remaining, count, 5, |owner| owner.id, crate::codec::validate_owner)?;
        BackendState::Snmalloc(crate::snmalloc::State { owners, global })
    } else {
        let global = GlobalState::from(take::<MimallocGlobal>(&mut remaining)?);
        let owners = read_owners::<MimallocOwner, Owner>(&mut remaining, count, 4, |owner| owner.id, validate_mimalloc_owner)?;
        BackendState::Mimalloc(crate::mimalloc::State { owners, global })
    };
    if !remaining.is_empty() {
        return Err(error(ErrorKind::LengthMismatch));
    }
    Ok(Snapshot { header, backend })
}
