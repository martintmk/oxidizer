// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

use seismograph::recorder::event::EventKind;

pub(crate) fn enable_recording() {
    static INITIALIZE: std::sync::Once = std::sync::Once::new();

    // Reconfiguring capacity restarts the process-wide session and can drop another test's events.
    INITIALIZE.call_once(|| {
        seismograph::recorder({
            let mut updated = seismograph::recorder::Configuration::default();
            updated.policies.general_events = seismograph::recorder::Policy::enabled();
            updated.event_capacity_per_thread = if cfg!(miri) {
                seismograph::recorder::EventBufferCapacity::new(64)
            } else {
                seismograph::recorder::EventBufferCapacity::default()
            };
            updated
        });
    });
}

pub(crate) fn recorded_test_events(kind: EventKind) -> usize {
    seismograph::recorder::current_thread_events()
        .unwrap()
        .iter()
        .filter(|event| event.kind == kind)
        .count()
}
