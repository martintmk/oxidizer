// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Logical inputs, findings, and shared configuration for hotspot analysis.

use std::time::Duration;

use crate::Snapshot;
use crate::allocations::AllocationSnapshot;
use crate::cache::CacheSnapshot;
use crate::io::IoSnapshot;
use crate::primitives::PrimitiveSnapshot;
use crate::runtime::RuntimeSnapshot;

/// Shared thresholds and result limits used by hotspot detectors.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Config {
    /// Allocation size that creates a medium finding.
    pub large_allocation_bytes: u64,
    /// Allocation size that creates a high finding.
    pub very_large_allocation_bytes: u64,
    /// Allocation count required for churn analysis.
    pub high_allocation_count: u64,
    /// Total allocated bytes required for churn analysis.
    pub high_allocated_bytes: u64,
    /// Retained contention events required for a finding.
    pub contention_events: u64,
    /// Poll duration that creates a medium finding.
    pub long_async_poll: Duration,
    /// Poll duration that creates a high finding.
    pub very_long_async_poll: Duration,
    /// Poll duration counted as slow for per-task frequency analysis.
    pub slow_task_poll: Duration,
    /// Percentage of slow polls required for a per-task finding.
    pub slow_task_poll_percent: u64,
    /// Blocking queue duration that creates a finding.
    pub long_blocking_queue: Duration,
    /// Blocking queue duration that creates a high finding.
    pub very_long_blocking_queue: Duration,
    /// Blocking execution duration that creates a finding.
    pub long_blocking_execution: Duration,
    /// Cache lookups required before hit-rate analysis.
    pub cache_lookups: u64,
    /// Cache miss percentage that creates a finding.
    pub cache_miss_percent: u64,
    /// Maximum findings emitted by one detector category.
    pub max_category_findings: usize,
    /// Maximum per-task slow-poll findings.
    pub max_slow_poll_task_findings: usize,
    /// Maximum findings retained in the final report.
    pub max_findings: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            large_allocation_bytes: 256 * 1024,
            very_large_allocation_bytes: 1024 * 1024,
            high_allocation_count: 1_000,
            high_allocated_bytes: 8 * 1024 * 1024,
            contention_events: 50,
            long_async_poll: Duration::from_millis(10),
            very_long_async_poll: Duration::from_millis(50),
            slow_task_poll: Duration::from_micros(500),
            slow_task_poll_percent: 10,
            long_blocking_queue: Duration::from_millis(50),
            very_long_blocking_queue: Duration::from_millis(500),
            long_blocking_execution: Duration::from_millis(250),
            cache_lookups: 100,
            cache_miss_percent: 50,
            max_category_findings: 8,
            max_slow_poll_task_findings: 5,
            max_findings: 20,
        }
    }
}

impl Config {
    /// Returns whether an async poll crosses the configured threshold.
    #[must_use]
    pub fn is_long_async_poll(&self, max_poll: Duration, samples: usize) -> bool {
        max_poll >= self.long_async_poll && (samples >= 3 || max_poll >= self.very_long_async_poll)
    }

    /// Returns whether a scheduling delay crosses the configured threshold.
    #[must_use]
    pub fn is_long_scheduling_delay(&self, max_delay: Duration, samples: usize) -> bool {
        self.is_long_async_poll(max_delay, samples)
    }

    /// Returns whether a blocking queue delay crosses the configured threshold.
    #[must_use]
    pub fn is_long_blocking_queue(&self, max_queue: Duration, executions: u64) -> bool {
        max_queue >= self.long_blocking_queue && executions >= 3
    }

    /// Returns whether a blocking execution crosses the configured threshold.
    #[must_use]
    pub fn is_long_blocking_execution(&self, execution: Duration) -> bool {
        execution >= self.long_blocking_execution
    }
}

/// Logical model consumed by hotspot detectors.
#[derive(Clone, Copy, Debug)]
pub struct Model<'a> {
    /// Allocation evidence, when allocator data is available.
    pub allocations: Option<&'a AllocationSnapshot>,
    /// Primitive contention evidence.
    pub primitives: &'a PrimitiveSnapshot,
    /// Runtime, worker, and task evidence.
    pub runtime: &'a RuntimeSnapshot,
    /// I/O evidence.
    pub io: &'a IoSnapshot,
    /// Cache evidence.
    pub cache: &'a CacheSnapshot,
}

impl<'a> From<&'a Snapshot> for Model<'a> {
    fn from(snapshot: &'a Snapshot) -> Self {
        Self {
            allocations: snapshot.allocations(),
            primitives: snapshot.primitives(),
            runtime: snapshot.runtime(),
            io: snapshot.io(),
            cache: snapshot.cache(),
        }
    }
}

/// Severity assigned to one finding.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Severity {
    /// Evidence warrants investigation.
    Medium,
    /// Evidence indicates a high-impact or failure condition.
    High,
}

impl Severity {
    /// Returns the stable display label.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Medium => "Medium",
            Self::High => "High",
        }
    }
}

/// Subsystem associated with one finding.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Category {
    /// Allocation behavior.
    Allocation,
    /// Synchronization contention.
    Contention,
    /// Async runtime behavior.
    AsyncRuntime,
    /// Blocking runtime behavior.
    BlockingRuntime,
    /// Cache behavior.
    Cache,
    /// I/O behavior.
    Io,
}

impl Category {
    /// Returns the stable display label.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Allocation => "Allocation",
            Self::Contention => "Contention",
            Self::AsyncRuntime => "Async runtime",
            Self::BlockingRuntime => "Blocking runtime",
            Self::Cache => "Cache",
            Self::Io => "I/O",
        }
    }
}

/// One evidence-backed hotspot finding.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Finding {
    /// Finding severity.
    pub severity: Severity,
    /// Finding category.
    pub category: Category,
    /// Short finding title.
    pub title: String,
    /// Measurements that caused the finding.
    pub evidence: String,
    /// Best retained source or resource location.
    pub location: String,
    /// Explanation of the observed cost.
    pub explanation: String,
    /// Instructions for an implementation agent.
    pub agent_instruction: String,
    /// Numeric value used to rank findings.
    pub score: u64,
}

/// Findings produced by all configured detectors.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Report {
    /// Ranked findings.
    pub findings: Vec<Finding>,
    /// Warning about event loss, when loss can affect interpretation.
    pub capture_warning: Option<String>,
}
