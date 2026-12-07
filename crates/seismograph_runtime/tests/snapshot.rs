// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Runtime source payload compatibility and validation.

#![expect(clippy::unwrap_used, reason = "test failures use unwrap for concise backtraces")]

use seismograph::recorder::event::{BacktraceCapture, EventTimestamp};
use seismograph::recorder::runtime::{RuntimeId, TypeDescriptorId};
use seismograph_runtime::snapshot::{self, ErrorKind, RuntimeState, source};
use serde::Serialize;

#[derive(Serialize)]
struct WireSnapshot {
    runtimes: Vec<WireRuntime>,
    task_locations: Vec<WireTaskLocation>,
}

#[derive(Serialize)]
struct WireRuntime {
    id: u64,
    name: &'static str,
    lifecycle_backtraces: u8,
    state: u8,
    created_at: u64,
    retired_at: Option<u64>,
    task_locations: Vec<WireTaskLocation>,
}

#[derive(Serialize)]
struct WireTaskLocation {
    type_descriptor: u64,
    file: &'static str,
    line: u32,
    column: u32,
}

fn fixture() -> WireSnapshot {
    WireSnapshot {
        runtimes: vec![WireRuntime {
            id: 1,
            name: "primary",
            lifecycle_backtraces: 1,
            state: 1,
            created_at: 3,
            retired_at: None,
            task_locations: vec![WireTaskLocation {
                type_descriptor: 7,
                file: "src/runtime.rs",
                line: 8,
                column: 9,
            }],
        }],
        task_locations: vec![WireTaskLocation {
            type_descriptor: 10,
            file: "src/stopped.rs",
            line: 11,
            column: 12,
        }],
    }
}

fn encoded(wire: &WireSnapshot) -> Vec<u8> {
    let mut bytes = b"SEISRUNT".to_vec();
    bytes.extend(2_u16.to_le_bytes());
    bytes.extend(14_u16.to_le_bytes());
    bytes.extend(postcard::to_allocvec(wire).unwrap());
    bytes
}

#[test]
fn independent_postcard_payload_preserves_runtime_and_task_locations() {
    let snapshot = snapshot::decode(&encoded(&fixture())).unwrap();
    let runtime = &snapshot.runtimes[0];
    assert_eq!(runtime.id, RuntimeId::from_raw(1).unwrap());
    assert_eq!(runtime.name, "primary");
    assert_eq!(runtime.lifecycle_backtraces, BacktraceCapture::Configured);
    assert_eq!(runtime.state, RuntimeState::Running);
    assert_eq!(runtime.created_at, EventTimestamp::from_ticks(3));
    assert_eq!(runtime.retired_at, None);
    assert_eq!(
        runtime.task_locations,
        vec![snapshot::TaskLocation::new(
            TypeDescriptorId::from_raw(7).unwrap(),
            "src/runtime.rs",
            8,
            9
        )]
    );
    assert_eq!(
        snapshot.task_locations,
        vec![snapshot::TaskLocation::new(
            TypeDescriptorId::from_raw(10).unwrap(),
            "src/stopped.rs",
            11,
            12
        )]
    );
}

#[test]
fn lifecycle_variants_and_full_timestamp_range_round_trip() {
    let mut wire = fixture();
    for (policy, state) in [(2, 2), (3, 3)] {
        wire.runtimes.push(WireRuntime {
            id: u64::from(state),
            name: "",
            lifecycle_backtraces: policy,
            state,
            created_at: u64::MAX,
            retired_at: Some(u64::MAX),
            task_locations: Vec::new(),
        });
    }
    let snapshot = snapshot::decode(&encoded(&wire)).unwrap();
    assert_eq!(snapshot.runtimes[1].state, RuntimeState::Stopping);
    assert_eq!(snapshot.runtimes[1].lifecycle_backtraces, BacktraceCapture::Never);
    assert_eq!(snapshot.runtimes[2].state, RuntimeState::Stopped);
    assert_eq!(snapshot.runtimes[2].lifecycle_backtraces, BacktraceCapture::Always);
    assert_eq!(snapshot.runtimes[2].created_at.ticks(), u64::MAX);
    assert_eq!(snapshot.runtimes[2].retired_at.unwrap().ticks(), u64::MAX);
    assert_eq!(snapshot::decode(&snapshot::encode(&snapshot).unwrap()).unwrap(), snapshot);
}

#[test]
fn empty_snapshots_and_minimum_locations_round_trip() {
    for value in [
        snapshot::Snapshot::new(),
        snapshot::Snapshot::new().task_locations(vec![snapshot::TaskLocation::new(
            TypeDescriptorId::from_raw(u64::MAX).unwrap(),
            "",
            0,
            u32::MAX,
        )]),
    ] {
        assert_eq!(snapshot::decode(&snapshot::encode(&value).unwrap()).unwrap(), value);
    }
}

#[test]
fn truncated_invalid_utf8_and_trailing_payloads_are_rejected() {
    let bytes = encoded(&fixture());
    for length in 0..bytes.len() {
        assert_eq!(snapshot::decode(&bytes[..length]).unwrap_err().kind(), ErrorKind::Malformed);
    }
    for name in [b"primary".as_slice(), b"src/runtime.rs", b"src/stopped.rs"] {
        let mut invalid = bytes.clone();
        let offset = invalid.windows(name.len()).position(|window| window == name).unwrap();
        invalid[offset] = 0xff;
        assert_eq!(snapshot::decode(&invalid).unwrap_err().kind(), ErrorKind::Malformed);
    }
    let mut trailing = bytes;
    trailing.push(0);
    assert_eq!(snapshot::decode(&trailing).unwrap_err().kind(), ErrorKind::Malformed);
}

#[test]
fn invalid_identities_and_lifecycle_values_are_rejected() {
    for field in 0..5 {
        let mut wire = fixture();
        match field {
            0 => wire.runtimes[0].id = 0,
            1 => wire.runtimes[0].lifecycle_backtraces = 0,
            2 => wire.runtimes[0].state = 4,
            3 => wire.runtimes[0].task_locations[0].type_descriptor = 0,
            _ => wire.task_locations[0].type_descriptor = 0,
        }
        assert_eq!(snapshot::decode(&encoded(&wire)).unwrap_err().kind(), ErrorKind::Malformed);
    }
    let bytes = encoded(&fixture());
    for prefix in [Vec::new(), vec![0]] {
        let mut invalid = bytes[..12].to_vec();
        invalid.extend(prefix);
        invalid.extend(postcard::to_allocvec(&usize::MAX).unwrap());
        assert_eq!(snapshot::decode(&invalid).unwrap_err().kind(), ErrorKind::Malformed);
    }
}

#[test]
fn old_versions_are_rejected_with_stable_error_categories() {
    let mut bytes = encoded(&fixture());
    bytes[8..10].copy_from_slice(&1_u16.to_le_bytes());
    let error = snapshot::decode(&bytes).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::UnsupportedWireVersion(1));
    assert_eq!(error.to_string(), "unsupported runtime source wire version 1");
    assert!(std::error::Error::source(&error).is_none());
    bytes[8..10].copy_from_slice(&2_u16.to_le_bytes());
    for schema in [12_u16, 13, u16::MAX] {
        bytes[10..12].copy_from_slice(&schema.to_le_bytes());
        let error = snapshot::decode(&bytes).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::UnsupportedSchemaVersion(schema));
        assert!(!source::supports_schema_version(schema));
    }
    bytes[0] = 0;
    let error = snapshot::decode(&bytes).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Malformed);
    assert_eq!(error.to_string(), "malformed runtime source payload");
}
