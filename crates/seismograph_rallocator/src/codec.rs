// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Bounded native inventory encoding and validation.

use crate::native::{ObservationSource, Owner, Snapshot};
use crate::snapshot::{self, Header};

/// Maximum inventory rows admitted by the wire codec.
pub const MAX_OWNERS: usize = 65_536;
const VALIDATION_CHUNK: usize = 1024;

/// Stable category of a native codec failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ErrorKind {
    /// The payload magic does not identify allocator observations.
    InvalidMagic,
    /// The schema is not supported by the selected decoder.
    UnsupportedSchema(u16),
    /// The payload ended before all fields were available.
    Truncated,
    /// Extra input or output bytes were supplied.
    LengthMismatch,
    /// A count exceeds the bounded inventory limit or representable length.
    LengthOverflow,
    /// A boolean, enum, reserved field or inventory invariant is invalid.
    Malformed,
    /// An endpoint appears more than once.
    DuplicateOwner,
    /// A backend tag is not supported by this decoder.
    UnsupportedBackend(u8),
}

/// A native inventory encoding or decoding failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Error {
    kind: ErrorKind,
}

impl Error {
    /// Returns the stable failure category.
    #[must_use]
    pub const fn kind(self) -> ErrorKind {
        self.kind
    }
}

impl core::fmt::Display for Error {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str("native allocator payload: ")?;
        match self.kind {
            ErrorKind::InvalidMagic => f.write_str("the magic bytes are invalid"),
            ErrorKind::UnsupportedSchema(schema) => write!(f, "schema {schema} is unsupported by this decoder"),
            ErrorKind::Truncated => f.write_str("the payload ended before all fields were available"),
            ErrorKind::LengthMismatch => f.write_str("the buffer length does not match the encoded payload"),
            ErrorKind::LengthOverflow => f.write_str("the inventory count or payload length exceeds the supported limit"),
            ErrorKind::Malformed => f.write_str("a field or inventory invariant is invalid"),
            ErrorKind::DuplicateOwner => f.write_str("owner identifiers must be nonzero and unique"),
            ErrorKind::UnsupportedBackend(backend) => write!(f, "backend tag {backend} is unsupported"),
        }
    }
}

impl core::error::Error for Error {}

pub(crate) const fn error(kind: ErrorKind) -> Error {
    Error { kind }
}

pub(crate) fn validate_count(header: &Header, count: usize) -> Result<(), Error> {
    if count > MAX_OWNERS {
        return Err(error(ErrorKind::LengthOverflow));
    }
    if header.owner_count < count as u64 || header.owners_complete && header.owner_count != count as u64 {
        return Err(error(ErrorKind::Malformed));
    }
    Ok(())
}

pub(crate) fn validate_owners<T>(
    header: &Header,
    owners: &[T],
    id: impl Fn(&T) -> u64,
    validate_owner: impl Fn(&T) -> Result<(), Error>,
) -> Result<(), Error> {
    validate_count(header, owners.len())?;
    for (index, chunk) in owners.chunks(VALIDATION_CHUNK).enumerate() {
        let mut scratch = [0_u64; VALIDATION_CHUNK];
        let ids = &mut scratch[..chunk.len()];
        for (target, owner) in ids.iter_mut().zip(chunk) {
            *target = id(owner);
            if *target == 0 {
                return Err(error(ErrorKind::DuplicateOwner));
            }
            validate_owner(owner)?;
        }
        ids.sort_unstable();
        if ids.windows(2).any(|pair| pair[0] == pair[1])
            || owners[..index * VALIDATION_CHUNK]
                .iter()
                .any(|owner| ids.binary_search(&id(owner)).is_ok())
        {
            return Err(error(ErrorKind::DuplicateOwner));
        }
    }
    Ok(())
}

pub(crate) fn validate_owner(owner: &Owner) -> Result<(), Error> {
    match (owner.source, owner.observation.as_ref()) {
        (ObservationSource::Unobserved | ObservationSource::Unavailable, Some(_))
        | (ObservationSource::Published | ObservationSource::IdleInspection, None) => Err(error(ErrorKind::Malformed)),
        (ObservationSource::IdleInspection, Some(observation))
            if owner.leased || observation.generation != owner.generation || observation.session_id != 0 || observation.thread_id != 0 =>
        {
            Err(error(ErrorKind::Malformed))
        }
        _ => Ok(()),
    }
}

fn header(snapshot: &Snapshot) -> Header {
    Header {
        captured_nanos: snapshot.captured_nanos,
        session_id: snapshot.session_id,
        round: snapshot.round,
        owner_count: snapshot.owner_count,
        owners_complete: snapshot.owners_complete,
        publication_enabled: snapshot.publication_enabled,
    }
}

/// Exact current-schema snmalloc output length.
///
/// # Errors
/// Rejects inventories beyond the bound and invalid owner metadata.
pub fn encoded_len(snapshot: &Snapshot) -> Result<usize, Error> {
    encoded_len_with_owners(snapshot, &snapshot.owners)
}

/// Exact snmalloc length using borrowed inventory rows instead of `snapshot.owners`.
///
/// Does not allocate or deallocate through any allocator. Duplicate validation
/// sorts fixed 8 KiB stack chunks without modifying the supplied inventory.
/// `snapshot.owner_count` and `owners_complete` describe this supplied slice.
/// This function ignores `snapshot.owners`.
///
/// # Errors
/// Rejects inventories beyond the bound and invalid owner metadata.
pub fn encoded_len_with_owners(snapshot: &Snapshot, owners: &[Owner]) -> Result<usize, Error> {
    snapshot::encoded_len_snmalloc(&header(snapshot), &snapshot.global, owners)
}

/// Encodes a native inventory into an exactly sized output.
///
/// Does not allocate. Never serialize while borrowing a native owner core.
///
/// # Errors
/// Rejects invalid inventories and buffers differing from [`encoded_len`].
pub fn encode(snapshot: &Snapshot, output: &mut [u8]) -> Result<usize, Error> {
    encode_with_owners(snapshot, &snapshot.owners, output)?;
    Ok(output.len())
}

/// Encodes metadata and borrowed inventory rows without allocating.
///
/// Ignores `snapshot.owners`. All inventory validation uses `owners`, as in
/// [`encoded_len_with_owners`]. The caller can keep rows and output System-backed
/// so collecting telemetry never changes native allocator observations.
/// This function does not allocate or deallocate through any allocator.
/// Never serialize while borrowing a native owner core.
///
/// # Errors
/// Rejects invalid inventories and output lengths differing from
/// [`encoded_len_with_owners`].
pub fn encode_with_owners(snapshot: &Snapshot, owners: &[Owner], output: &mut [u8]) -> Result<(), Error> {
    snapshot::encode_snmalloc(&header(snapshot), &snapshot.global, owners, output)
}

/// Decodes a bounded snmalloc inventory from the current schema.
///
/// # Errors
/// Reports malformed, truncated, duplicate, oversized and trailing input.
pub fn decode(input: &[u8]) -> Result<Snapshot, Error> {
    snapshot::decode_snmalloc(input)
}
