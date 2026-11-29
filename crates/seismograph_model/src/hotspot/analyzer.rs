// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Detector orchestration and report ranking.

use std::cmp::Ordering;
use std::fmt::Debug;

use super::detectors::{AllocationDetector, CacheDetector, ContentionDetector, IoDetector, RuntimeDetector};
use super::model::{Config, Finding, Model, Report};

/// One reusable hotspot detector implementation.
pub trait Hotspot: Debug + Send + Sync {
    /// Returns the stable detector name.
    fn name(&self) -> &'static str;

    /// Appends findings for the supplied logical model.
    fn analyze(&self, model: Model<'_>, config: &Config, findings: &mut Vec<Finding>);
}

/// Configured collection of hotspot detectors.
#[derive(Debug)]
pub struct Analyzer {
    config: Config,
    hotspots: Vec<Box<dyn Hotspot>>,
}

impl Default for Analyzer {
    fn default() -> Self {
        Self {
            config: Config::default(),
            hotspots: vec![
                Box::new(AllocationDetector),
                Box::new(ContentionDetector),
                Box::new(RuntimeDetector),
                Box::new(CacheDetector),
                Box::new(IoDetector),
            ],
        }
    }
}

impl Analyzer {
    /// Creates an analyzer with the built-in detectors and custom configuration.
    #[must_use]
    pub fn new(config: Config) -> Self {
        Self { config, ..Self::default() }
    }

    /// Creates an analyzer with an explicit detector list.
    #[must_use]
    pub fn with_hotspots(config: Config, hotspots: Vec<Box<dyn Hotspot>>) -> Self {
        Self { config, hotspots }
    }

    /// Adds one detector to this analyzer.
    #[must_use]
    pub fn with_hotspot(mut self, hotspot: impl Hotspot + 'static) -> Self {
        self.hotspots.push(Box::new(hotspot));
        self
    }

    /// Returns the shared detector configuration.
    #[must_use]
    pub fn config(&self) -> &Config {
        &self.config
    }

    /// Iterates over the registered detectors.
    pub fn hotspots(&self) -> impl ExactSizeIterator<Item = &dyn Hotspot> {
        self.hotspots.iter().map(Box::as_ref)
    }

    /// Runs every detector and returns a ranked report.
    #[must_use]
    pub fn analyze<'a>(&self, model: impl Into<Model<'a>>) -> Report {
        let model = model.into();
        let mut findings = Vec::new();
        for hotspot in &self.hotspots {
            hotspot.analyze(model, &self.config, &mut findings);
        }
        findings.sort_unstable_by(compare_findings);
        findings.dedup_by(|left, right| left.category == right.category && left.title == right.title && left.location == right.location);
        findings.truncate(self.config.max_findings);
        let (total_events, lost_events) = model
            .allocations
            .map_or((model.primitives.total_events, model.primitives.lost_events), |allocations| {
                (allocations.total_events, allocations.lost_events)
            });
        Report {
            findings,
            capture_warning: capture_warning(total_events, lost_events),
        }
    }
}

/// Runs the built-in detectors with the default configuration.
#[must_use]
pub fn analyze(snapshot: &crate::Snapshot) -> Report {
    Analyzer::default().analyze(snapshot)
}

fn capture_warning(total_events: u64, lost_events: u64) -> Option<String> {
    if total_events == 0 || u128::from(lost_events) * 100 < u128::from(total_events) * 5 {
        return None;
    }
    let tenths = u128::from(lost_events).saturating_mul(1_000) / u128::from(total_events);
    Some(format!(
        "{}.{:01}% of accepted telemetry was overwritten. Findings are retained lower-bound evidence.",
        tenths / 10,
        tenths % 10
    ))
}

fn compare_findings(left: &Finding, right: &Finding) -> Ordering {
    right
        .severity
        .cmp(&left.severity)
        .then_with(|| right.score.cmp(&left.score))
        .then_with(|| left.category.cmp(&right.category))
        .then_with(|| left.location.cmp(&right.location))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hotspot::{Category, Severity};

    #[derive(Debug)]
    struct TestDetector;

    impl Hotspot for TestDetector {
        fn name(&self) -> &'static str {
            "test"
        }

        fn analyze(&self, _model: Model<'_>, config: &Config, findings: &mut Vec<Finding>) {
            findings.push(Finding {
                severity: Severity::Medium,
                category: Category::AsyncRuntime,
                title: "test".into(),
                evidence: "configured".into(),
                location: "test".into(),
                explanation: "test".into(),
                agent_instruction: "test".into(),
                score: u64::try_from(config.max_findings).unwrap(),
            });
        }
    }

    #[test]
    fn analyzer_exposes_builtin_and_custom_detectors() {
        let analyzer = Analyzer::default().with_hotspot(TestDetector);
        assert_eq!(
            analyzer.hotspots().map(Hotspot::name).collect::<Vec<_>>(),
            ["allocations", "contention", "runtime", "cache", "io", "test"]
        );
    }
}
