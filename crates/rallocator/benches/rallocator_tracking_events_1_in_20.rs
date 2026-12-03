// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Allocation benchmark sampling one in 20 objects without backtraces.

mod workloads;

rallocator::rallocator!();

fn main() {
    seismograph::recorder({ let mut updated = seismograph::recorder::Configuration::default(); updated.allocations = { let mut updated = seismograph::recorder::Policy::default(); updated.enabled = true; updated.event_sampling = seismograph::recorder::EventSampling::one_in(20).expect("20 is within the supported nonzero sampling range"); updated }; updated });
    workloads::run("rallocator_tracking_events_1_in_20");
}
