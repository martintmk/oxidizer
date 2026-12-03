// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Allocation benchmark with active caller tracking.

mod workloads;

rallocator::rallocator!();

fn main() {
    seismograph::recorder({ let mut updated = seismograph::recorder::Configuration::default(); updated.allocations = { let mut updated = seismograph::recorder::Policy::default(); updated.enabled = true; updated.capture_backtraces = true; updated }; updated });
    workloads::run("tracking_all_callers");
}
