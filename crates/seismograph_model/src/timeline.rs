// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

#![expect(
    missing_docs,
    reason = "extracted field-based timeline records retain their existing self-describing compatibility surface"
)]

//! Retained execution evidence. Gaps are unobserved, never proof of an idle executor.

use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TimeWindow {
    pub start: u64,
    pub end: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Interval {
    pub start: u64,
    pub end: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PollExecution {
    pub interval: Interval,
    pub scheduling_delay: Option<Duration>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ExecutionMetrics {
    pub poll_count: u64,
    pub median_poll: Option<Duration>,
    pub maximum_poll: Option<Duration>,
    pub polls: Vec<Interval>,
    pub poll_executions: Vec<PollExecution>,
    pub ready: Arc<[Interval]>,
    pub poll_samples: Vec<Duration>,
    pub ready_samples: Arc<[Duration]>,
    pub wake_samples: Arc<[Duration]>,
}

impl ExecutionMetrics {
    pub fn finish(&mut self, _window: Option<TimeWindow>) {
        self.poll_count = u64::try_from(self.poll_samples.len()).unwrap_or(u64::MAX);
        self.maximum_poll = self.poll_samples.iter().copied().max();
        self.median_poll = median(&mut self.poll_samples);
        self.poll_executions
            .sort_unstable_by_key(|poll| (poll.interval.start, poll.interval.end));
        self.polls = union(&self.polls);
    }
}

pub fn median(samples: &mut [Duration]) -> Option<Duration> {
    if samples.is_empty() {
        return None;
    }
    let middle = samples.len() / 2;
    let even = samples.len().is_multiple_of(2);
    let (lower, upper, _) = samples.select_nth_unstable(middle);
    if even {
        let lower = lower.iter().copied().max()?;
        Some(lower + upper.checked_sub(lower).unwrap_or_default() / 2)
    } else {
        Some(*upper)
    }
}

#[must_use]
pub fn union(intervals: &[Interval]) -> Vec<Interval> {
    let mut ordered = intervals
        .iter()
        .copied()
        .filter(|interval| interval.start <= interval.end)
        .collect::<Vec<_>>();
    ordered.sort_unstable_by_key(|interval| (interval.start, interval.end));
    let mut merged: Vec<Interval> = Vec::new();
    for interval in ordered {
        if let Some(last) = merged.last_mut()
            && interval.start <= last.end
        {
            last.end = last.end.max(interval.end);
        } else {
            merged.push(interval);
        }
    }
    merged
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HistogramBin {
    pub lower: Duration,
    pub upper: Duration,
    pub count: u64,
}

pub const HISTOGRAM_BINS: usize = 12;

/// Equal-width inclusive duration buckets across the observed minimum and maximum.
#[must_use]
pub fn histogram(samples: &[Duration], count: usize) -> Vec<HistogramBin> {
    if count == 0 || samples.is_empty() {
        return Vec::new();
    }
    let Some(&minimum) = samples.iter().min() else {
        return Vec::new();
    };
    let Some(&maximum) = samples.iter().max() else {
        return Vec::new();
    };
    let minimum = minimum.as_nanos();
    let maximum = maximum.as_nanos();
    let span = maximum - minimum + 1;
    let requested = count.min(HISTOGRAM_BINS);
    let requested = requested as u128;
    let count = usize::try_from(span.min(requested)).unwrap_or(HISTOGRAM_BINS);
    let count_u128 = count as u128;
    let minimum_u128 = minimum;
    let mut result = (0..count)
        .map(|index| {
            let index = index as u128;
            let lower = minimum_u128 + index * span / count_u128;
            let upper = minimum_u128 + (index + 1) * span / count_u128 - 1;
            HistogramBin {
                lower: duration_from_nanos(lower),
                upper: duration_from_nanos(upper),
                count: 0,
            }
        })
        .collect::<Vec<_>>();
    for sample in samples {
        let index = result.partition_point(|bin| bin.upper < *sample);
        result[index].count += 1;
    }
    result
}

#[must_use]
pub fn populated_histogram(samples: &[Duration], count: usize) -> Vec<HistogramBin> {
    histogram(samples, count).into_iter().filter(|bin| bin.count != 0).collect()
}

fn duration_from_nanos(nanos: u128) -> Duration {
    const NANOS_PER_SECOND: u128 = 1_000_000_000;
    Duration::new(
        u64::try_from(nanos / NANOS_PER_SECOND).unwrap_or(u64::MAX),
        u32::try_from(nanos % NANOS_PER_SECOND).unwrap_or_default(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(nanos: u64) -> Duration {
        Duration::from_nanos(nanos)
    }

    fn ds<const N: usize>(nanos: [u64; N]) -> [Duration; N] {
        nanos.map(d)
    }

    #[test]
    fn median_is_exact_not_average_and_distinguishes_zero() {
        assert_eq!(
            (
                median(&mut []),
                median(&mut ds([0])),
                median(&mut ds([1, 2, 900])),
                median(&mut ds([9, 1, 4, 2])),
                median(&mut ds([u64::MAX, u64::MAX - 2])),
            ),
            (None, Some(d(0)), Some(d(2)), Some(d(3)), Some(d(u64::MAX - 1)))
        );
    }

    #[test]
    fn finishing_metrics_preserves_ordered_poll_executions_before_merging_activity() {
        let mut metrics = ExecutionMetrics {
            polls: vec![Interval { start: 5, end: 10 }, Interval { start: 1, end: 6 }],
            poll_executions: vec![
                PollExecution {
                    interval: Interval { start: 5, end: 10 },
                    scheduling_delay: Some(d(2)),
                },
                PollExecution {
                    interval: Interval { start: 1, end: 6 },
                    scheduling_delay: None,
                },
            ],
            poll_samples: vec![d(5), d(5)],
            ..ExecutionMetrics::default()
        };

        metrics.finish(None);

        assert_eq!(
            metrics.poll_executions,
            [
                PollExecution {
                    interval: Interval { start: 1, end: 6 },
                    scheduling_delay: None,
                },
                PollExecution {
                    interval: Interval { start: 5, end: 10 },
                    scheduling_delay: Some(d(2)),
                }
            ]
        );
        assert_eq!(metrics.polls, [Interval { start: 1, end: 10 }]);
    }

    #[test]
    fn histogram_retains_zero_and_extreme_samples_once() {
        let samples = ds([0, 0, 1, 2, 3, 4, 1_000_000, u64::MAX]);
        let bins = histogram(&samples, 12);
        assert_eq!(bins.iter().map(|bin| bin.count).sum::<u64>(), 8);
        assert_eq!(bins.first().unwrap().lower, d(0));
        assert_eq!(bins.last().unwrap().upper, d(u64::MAX));
        assert!(bins.windows(2).all(|pair| pair[0].upper + d(1) == pair[1].lower));
    }

    #[test]
    fn histogram_uses_observed_minimum_and_maximum_boundaries() {
        assert_eq!(
            histogram(&ds([100, 110, 120]), 2),
            [
                HistogramBin {
                    lower: d(100),
                    upper: d(109),
                    count: 1
                },
                HistogramBin {
                    lower: d(110),
                    upper: d(120),
                    count: 2
                }
            ]
        );
        assert_eq!(
            histogram(&ds([42, 42]), HISTOGRAM_BINS),
            [HistogramBin {
                lower: d(42),
                upper: d(42),
                count: 2
            }]
        );
    }

    #[test]
    fn histogram_adapts_to_small_ranges_and_narrow_panels() {
        assert_eq!(histogram(&ds([0]), HISTOGRAM_BINS).len(), 1);
        assert_eq!(histogram(&ds([5, 6]), usize::MAX).len(), 2);
        assert_eq!(
            histogram(&ds([0, 10, u64::MAX]), 1),
            [HistogramBin {
                lower: d(0),
                upper: d(u64::MAX),
                count: 3
            }]
        );
        for width in 1..=HISTOGRAM_BINS {
            let bins = histogram(&ds([10, 20, 30, 40, 50]), width);
            assert_eq!(bins.len(), width);
            assert_eq!(bins.iter().map(|bin| bin.count).sum::<u64>(), 5);
            assert_eq!(bins.first().unwrap().lower, d(10));
            assert_eq!(bins.last().unwrap().upper, d(50));
            assert!(bins.windows(2).all(|pair| pair[0].upper + d(1) == pair[1].lower));
        }

        assert!(histogram(&[], HISTOGRAM_BINS).is_empty());
        assert!(histogram(&ds([1]), 0).is_empty());
    }

    #[test]
    fn populated_histogram_removes_empty_buckets_but_keeps_measured_zero() {
        let bins = populated_histogram(&ds([0, 10, 1_000_000]), HISTOGRAM_BINS);
        assert_eq!(bins.iter().map(|bin| bin.count).sum::<u64>(), 3);
        assert!(bins.iter().all(|bin| bin.count != 0));
        assert_eq!(bins[0].lower, d(0));
    }
}
