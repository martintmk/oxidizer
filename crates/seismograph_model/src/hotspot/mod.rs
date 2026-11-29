// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Configurable hotspot analysis over logical snapshot models.

mod analyzer;
mod detectors;
mod formatting;
mod model;

pub use analyzer::{Analyzer, Hotspot, analyze};
pub use detectors::{
    AllocationDetector, CacheDetector, ContentionDetector, IoDetector, RuntimeDetector, frequent_slow_poll_samples, long_async_poll,
    long_blocking_execution, long_blocking_queue, long_scheduling_delay,
};
pub use model::{Category, Config, Finding, Model, Report, Severity};
