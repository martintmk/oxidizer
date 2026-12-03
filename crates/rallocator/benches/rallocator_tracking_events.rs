// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Allocation benchmark with event recording but without backtraces.

mod workloads;

rallocator::rallocator!();

fn main() {
    seismograph::recorder({ let mut updated = seismograph::recorder::Configuration::default(); updated.allocations = { let mut updated = seismograph::recorder::Policy::default(); updated.enabled = true; updated }; updated });
    workloads::run("rallocator_tracking_events");
}
