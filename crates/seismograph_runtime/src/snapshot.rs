// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Runtime and task-location source snapshot model.
//!
//! [`encode`] writes the supplied runtimes and task locations.
//! [`decode`] reads them back and reports invalid payloads.

use std::borrow::Cow;

use seismograph::recorder::event::{BacktraceCapture, EventTimestamp};
use seismograph::recorder::runtime::{RuntimeId, TypeDescriptorId};
use serde::{Deserialize, Serialize};

const MAGIC: [u8; 8] = *b"SEISRUNT";
const WIRE_VERSION: u16 = 2;
const SCHEMA_VERSION: u16 = 14;
const HEADER_LEN: usize = 12;

/// Stable identity and schema metadata for the process-wide runtime source.
pub mod source {
    /// Stable source identity spelling `SEISRUNT` in ASCII.
    pub const ID: seismograph::snapshot::SourceId = seismograph::snapshot::SourceId::new(0x5345_4953_5255_4e54);
    /// Human-readable source name.
    pub(crate) const NAME: &str = "runtime";
    /// Current source payload schema version.
    pub const SCHEMA_VERSION: u16 = super::SCHEMA_VERSION;

    /// Returns true when this crate can decode the schema version.
    #[must_use]
    pub const fn supports_schema_version(version: u16) -> bool {
        version == SCHEMA_VERSION
    }
}

/// Logical lifecycle state of a runtime.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RuntimeState {
    /// The runtime accepts work.
    Running,
    /// The runtime is stopping.
    Stopping,
    /// The runtime has retired.
    Stopped,
}

impl RuntimeState {
    pub(crate) const fn wire_value(self) -> u8 {
        match self {
            Self::Running => 1,
            Self::Stopping => 2,
            Self::Stopped => 3,
        }
    }

    pub(crate) const fn from_wire_value(value: u8) -> Option<Self> {
        match value {
            1 => Some(Self::Running),
            2 => Some(Self::Stopping),
            3 => Some(Self::Stopped),
            _ => None,
        }
    }
}

/// Source location associated with one task descriptor.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct TaskLocation {
    /// Process-local task descriptor identity.
    pub type_descriptor: TypeDescriptorId,
    /// Source file that spawned the task.
    pub file: String,
    /// One-based source line that spawned the task.
    pub line: u32,
    /// One-based source column that spawned the task.
    pub column: u32,
}

impl TaskLocation {
    /// Creates a source location entry for one task descriptor.
    #[must_use]
    pub fn new(type_descriptor: TypeDescriptorId, file: impl Into<String>, line: u32, column: u32) -> Self {
        Self {
            type_descriptor,
            file: file.into(),
            line,
            column,
        }
    }
}

/// Point-in-time state of one logical runtime.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct Runtime {
    /// Process-monotonic runtime identity.
    pub id: RuntimeId,
    /// Caller-provided diagnostic name.
    pub name: String,
    /// Backtrace policy encoded by the source. Current runtime producers use `Configured`.
    pub lifecycle_backtraces: BacktraceCapture,
    /// Current logical lifecycle state.
    pub state: RuntimeState,
    /// Runtime creation time.
    pub created_at: EventTimestamp,
    /// Runtime retirement time, when stopped.
    pub retired_at: Option<EventTimestamp>,
    /// Task locations registered by this runtime.
    pub task_locations: Vec<TaskLocation>,
}

impl Runtime {
    /// Creates a running logical runtime snapshot entry with default lifecycle metadata.
    #[must_use]
    pub fn new(id: RuntimeId, name: impl Into<String>) -> Self {
        Self {
            id,
            name: name.into(),
            lifecycle_backtraces: BacktraceCapture::Configured,
            state: RuntimeState::Running,
            created_at: EventTimestamp::new(),
            retired_at: None,
            task_locations: Vec::new(),
        }
    }

    /// Sets the encoded lifecycle backtrace policy.
    #[must_use]
    pub const fn lifecycle_backtraces(mut self, lifecycle_backtraces: BacktraceCapture) -> Self {
        self.lifecycle_backtraces = lifecycle_backtraces;
        self
    }

    /// Sets the logical lifecycle state.
    #[must_use]
    pub const fn state(mut self, state: RuntimeState) -> Self {
        self.state = state;
        self
    }

    /// Sets the runtime creation timestamp.
    #[must_use]
    pub const fn created_at(mut self, created_at: EventTimestamp) -> Self {
        self.created_at = created_at;
        self
    }

    /// Sets the runtime retirement timestamp.
    #[must_use]
    pub const fn retired_at(mut self, retired_at: EventTimestamp) -> Self {
        self.retired_at = Some(retired_at);
        self
    }

    /// Sets the task locations registered by this runtime.
    #[must_use]
    pub fn task_locations(mut self, task_locations: Vec<TaskLocation>) -> Self {
        self.task_locations = task_locations;
        self
    }
}

/// Runtime source payload decoded from one snapshot.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct Snapshot {
    /// Active logical runtimes.
    pub runtimes: Vec<Runtime>,
    /// Process-wide task locations, including locations from stopped runtimes.
    pub task_locations: Vec<TaskLocation>,
}

impl Snapshot {
    /// Creates an empty runtime source snapshot.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            runtimes: Vec::new(),
            task_locations: Vec::new(),
        }
    }

    /// Sets the active logical runtimes.
    #[must_use]
    pub fn runtimes(mut self, runtimes: Vec<Runtime>) -> Self {
        self.runtimes = runtimes;
        self
    }

    /// Sets the process-wide task locations.
    #[must_use]
    pub fn task_locations(mut self, task_locations: Vec<TaskLocation>) -> Self {
        self.task_locations = task_locations;
        self
    }
}

/// Error reported while decoding a runtime source payload.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Error {
    kind: ErrorKind,
}

/// Stable category of a runtime source decoding error.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ErrorKind {
    /// The source payload is truncated or internally inconsistent.
    Malformed,
    /// The private wire framing version is unsupported.
    UnsupportedWireVersion(u16),
    /// The runtime telemetry schema version is unsupported.
    UnsupportedSchemaVersion(u16),
}

impl Error {
    const fn new(kind: ErrorKind) -> Self {
        Self { kind }
    }

    /// Returns the stable error category.
    #[must_use]
    pub const fn kind(self) -> ErrorKind {
        self.kind
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.kind {
            ErrorKind::Malformed => f.write_str("malformed runtime source payload"),
            ErrorKind::UnsupportedWireVersion(version) => write!(f, "unsupported runtime source wire version {version}"),
            ErrorKind::UnsupportedSchemaVersion(version) => write!(f, "unsupported runtime source schema version {version}"),
        }
    }
}

impl std::error::Error for Error {}

/// Decodes one runtime source payload.
///
/// # Errors
///
/// Returns an error when the payload has an unsupported version or malformed data.
pub fn decode(bytes: &[u8]) -> Result<Snapshot, Error> {
    let header = bytes.get(..HEADER_LEN).ok_or_else(malformed)?;
    if header[..MAGIC.len()] != MAGIC {
        return Err(malformed());
    }
    let wire = u16::from_le_bytes([header[8], header[9]]);
    if wire != WIRE_VERSION {
        return Err(Error::new(ErrorKind::UnsupportedWireVersion(wire)));
    }
    let schema = u16::from_le_bytes([header[10], header[11]]);
    if !source::supports_schema_version(schema) {
        return Err(Error::new(ErrorKind::UnsupportedSchemaVersion(schema)));
    }
    let (wire, remaining) = postcard::take_from_bytes::<WireSnapshot<'_>>(&bytes[HEADER_LEN..]).map_err(|_error| malformed())?;
    if !remaining.is_empty() {
        return Err(malformed());
    }
    wire.into_snapshot()
}

pub(crate) fn encoded_len(snapshot: &Snapshot) -> Option<usize> {
    let wire = WireSnapshot::from_snapshot(snapshot)?;
    postcard::experimental::serialized_size(&wire).ok()?.checked_add(HEADER_LEN)
}

/// Encodes the supplied runtimes and task locations.
///
/// # Errors
///
/// Returns an error if the supplied snapshot cannot be encoded.
pub fn encode(snapshot: &Snapshot) -> Result<Vec<u8>, Error> {
    let len = encoded_len(snapshot).ok_or_else(malformed)?;
    let mut bytes = vec![0; len];
    encode_into(snapshot, &mut bytes).map_err(|()| malformed())?;
    Ok(bytes)
}

pub(crate) fn encode_into(snapshot: &Snapshot, output: &mut [u8]) -> Result<(), ()> {
    let wire = WireSnapshot::from_snapshot(snapshot).ok_or(())?;
    let body_len = postcard::experimental::serialized_size(&wire).map_err(|_error| ())?;
    if body_len.checked_add(HEADER_LEN) != Some(output.len()) {
        return Err(());
    }
    output[..8].copy_from_slice(&MAGIC);
    output[8..10].copy_from_slice(&WIRE_VERSION.to_le_bytes());
    output[10..HEADER_LEN].copy_from_slice(&SCHEMA_VERSION.to_le_bytes());
    postcard::to_slice(&wire, &mut output[HEADER_LEN..]).map_err(|_error| ())?;
    Ok(())
}

#[derive(Deserialize, Serialize)]
struct WireSnapshot<'a> {
    #[serde(borrow)]
    runtimes: Vec<WireRuntime<'a>>,
    #[serde(borrow)]
    task_locations: Vec<WireTaskLocation<'a>>,
}

#[derive(Deserialize, Serialize)]
struct WireRuntime<'a> {
    id: u64,
    #[serde(borrow)]
    name: Cow<'a, str>,
    lifecycle_backtraces: u8,
    state: u8,
    created_at: u64,
    retired_at: Option<u64>,
    #[serde(borrow)]
    task_locations: Vec<WireTaskLocation<'a>>,
}

#[derive(Deserialize, Serialize)]
struct WireTaskLocation<'a> {
    type_descriptor: u64,
    #[serde(borrow)]
    file: Cow<'a, str>,
    line: u32,
    column: u32,
}

impl<'a> WireSnapshot<'a> {
    fn from_snapshot(snapshot: &'a Snapshot) -> Option<Self> {
        let runtimes = snapshot
            .runtimes
            .iter()
            .map(|runtime| {
                Some(WireRuntime {
                    id: runtime.id.get(),
                    name: Cow::Borrowed(&runtime.name),
                    lifecycle_backtraces: backtrace_wire_value(runtime.lifecycle_backtraces)?,
                    state: runtime.state.wire_value(),
                    created_at: runtime.created_at.ticks(),
                    retired_at: runtime.retired_at.map(EventTimestamp::ticks),
                    task_locations: runtime.task_locations.iter().map(WireTaskLocation::from_location).collect(),
                })
            })
            .collect::<Option<Vec<_>>>()?;
        Some(Self {
            runtimes,
            task_locations: snapshot.task_locations.iter().map(WireTaskLocation::from_location).collect(),
        })
    }

    fn into_snapshot(self) -> Result<Snapshot, Error> {
        let runtimes = self
            .runtimes
            .into_iter()
            .map(|runtime| {
                Ok(Runtime {
                    id: RuntimeId::from_raw(runtime.id).ok_or_else(malformed)?,
                    name: runtime.name.into_owned(),
                    lifecycle_backtraces: backtrace_from_wire_value(runtime.lifecycle_backtraces).ok_or_else(malformed)?,
                    state: RuntimeState::from_wire_value(runtime.state).ok_or_else(malformed)?,
                    created_at: EventTimestamp::from_ticks(runtime.created_at),
                    retired_at: runtime.retired_at.map(EventTimestamp::from_ticks),
                    task_locations: runtime
                        .task_locations
                        .into_iter()
                        .map(WireTaskLocation::into_location)
                        .collect::<Result<_, _>>()?,
                })
            })
            .collect::<Result<_, _>>()?;
        Ok(Snapshot {
            runtimes,
            task_locations: self
                .task_locations
                .into_iter()
                .map(WireTaskLocation::into_location)
                .collect::<Result<_, _>>()?,
        })
    }
}

impl<'a> WireTaskLocation<'a> {
    fn from_location(location: &'a TaskLocation) -> Self {
        Self {
            type_descriptor: location.type_descriptor.get(),
            file: Cow::Borrowed(&location.file),
            line: location.line,
            column: location.column,
        }
    }

    fn into_location(self) -> Result<TaskLocation, Error> {
        Ok(TaskLocation {
            type_descriptor: TypeDescriptorId::from_raw(self.type_descriptor).ok_or_else(malformed)?,
            file: self.file.into_owned(),
            line: self.line,
            column: self.column,
        })
    }
}

fn backtrace_wire_value(value: BacktraceCapture) -> Option<u8> {
    const WIRE_VALUES: [(BacktraceCapture, u8); 3] = [
        (BacktraceCapture::Configured, 1),
        (BacktraceCapture::Never, 2),
        (BacktraceCapture::Always, 3),
    ];
    WIRE_VALUES
        .into_iter()
        .find_map(|(capture, wire)| (capture == value).then_some(wire))
}

const fn backtrace_from_wire_value(value: u8) -> Option<BacktraceCapture> {
    match value {
        1 => Some(BacktraceCapture::Configured),
        2 => Some(BacktraceCapture::Never),
        3 => Some(BacktraceCapture::Always),
        _ => None,
    }
}

const fn malformed() -> Error {
    Error::new(ErrorKind::Malformed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encoder_requires_exact_capacity_without_modifying_rejected_buffers() {
        let snapshot = Snapshot::default();
        let len = encoded_len(&snapshot).unwrap();
        for size in [0, len - 1, len + 1] {
            let mut bytes = vec![0xaa; size];
            assert!(encode_into(&snapshot, &mut bytes).is_err());
            assert!(bytes.iter().all(|&byte| byte == 0xaa));
        }
        let mut bytes = vec![0; len];
        encode_into(&snapshot, &mut bytes).unwrap();
        assert_eq!(decode(&bytes).unwrap(), snapshot);
    }
}
