// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

#![forbid(unsafe_code)]
#![cfg_attr(coverage_nightly, feature(coverage_attribute))]

//! Logical models and analysis APIs for Seismograph snapshots.
//!
//! The crate converts retained recorder events into indexed runtime, task, and
//! thread models. User interfaces and other tools can query these models
//! without rebuilding event relationships.

/// Stable allocation identities reconstructed across reallocations.
pub mod allocation_identities;
pub mod allocations;
pub mod cache;
pub mod hotspot;
pub mod io;
pub mod operation;
pub mod primitives;
pub mod runtime;
mod runtime_state;
pub mod snapshot;
pub mod stack;
pub mod task_events;
pub mod thread_summary;
pub mod threads;
pub mod timeline;

pub use snapshot::Snapshot;
