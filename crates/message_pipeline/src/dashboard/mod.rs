use crate::domain::{MessageApproach, PipelineError};
use crate::telemetry::{TelemetryEvent, TelemetryEventType};
use chrono::{DateTime, Utc};
use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

#[derive(Clone, Debug, Default, Serialize)]
pub struct ApproachMetrics {
    pub acknowledged: usize,
    pub average_processing_ms: f64,
    pub average_wait_ms: f64,
    pub duplicate_skipped: usize,
    pub failed: usize,
    pub failure_percentage: f64,
    pub processing_now: usize,
    pub received: usize,
    pub succeeded: usize,
    pub throughput_per_minute: f64,
}

#[derive(Clone, Debug, Serialize)]
pub struct DashboardSnapshot {
    pub generated_at: DateTime<Utc>,
    pub lambda: ApproachMetrics,
    pub standalone: ApproachMetrics,
    pub recent_events: Vec<TelemetryEvent>,
}

#[derive(Clone, Debug)]
pub struct TelemetryDashboard {
    paths: Vec<PathBuf>,
}

impl TelemetryDashboard {
    pub fn new(paths: Vec<PathBuf>) -> Self {
        Self { paths }
    }

    pub async fn snapshot(&self) -> Result<DashboardSnapshot, PipelineError> {
        let events = self.read_events().await?;
        Ok(DashboardSnapshot {
            generated_at: Utc::now(),
            lambda: calculate_metrics(&events, MessageApproach::Lambda),
            standalone: calculate_metrics(&events, MessageApproach::Standalone),
            recent_events: recent_events(events),
        })
    }

    async fn read_events(&self) -> Result<Vec<TelemetryEvent>, PipelineError> {
        let mut events = Vec::new();
        for path in &self.paths {
            let content = tokio::fs::read_to_string(path).await.unwrap_or_default();
            events.extend(parse_jsonl_events(&content)?);
        }
        Ok(events)
    }
}

fn parse_jsonl_events(content: &str) -> Result<Vec<TelemetryEvent>, PipelineError> {
    serde_json::Deserializer::from_str(content)
        .into_iter::<TelemetryEvent>()
        .collect::<Result<Vec<_>, _>>()
        .map_err(PipelineError::Json)
}

fn recent_events(mut events: Vec<TelemetryEvent>) -> Vec<TelemetryEvent> {
    events.sort_by_key(|event| event.occurred_at);
    events.into_iter().rev().take(50).collect()
}

fn calculate_metrics(events: &[TelemetryEvent], approach: MessageApproach) -> ApproachMetrics {
    let approach_events = filtered_events(events, approach);
    let summaries = message_summaries(&approach_events);
    let received = count_type(&approach_events, TelemetryEventType::Received);
    let succeeded = count_type(&approach_events, TelemetryEventType::ProcessingSucceeded);
    let failed = count_type(&approach_events, TelemetryEventType::ProcessingFailed);
    ApproachMetrics {
        acknowledged: count_type(&approach_events, TelemetryEventType::Acknowledged),
        average_processing_ms: average_processing_ms(&summaries),
        average_wait_ms: average_wait_ms(&summaries),
        duplicate_skipped: count_type(&approach_events, TelemetryEventType::DuplicateSkipped),
        failed,
        failure_percentage: percentage(failed, succeeded + failed),
        processing_now: processing_now(&summaries),
        received,
        succeeded,
        throughput_per_minute: throughput_per_minute(&approach_events, succeeded),
    }
}

fn filtered_events(events: &[TelemetryEvent], approach: MessageApproach) -> Vec<TelemetryEvent> {
    events
        .iter()
        .filter(|event| event.approach == approach)
        .cloned()
        .collect()
}

#[derive(Clone, Default)]
struct MessageSummary {
    acknowledged: bool,
    failed: bool,
    received_at: Option<DateTime<Utc>>,
    started_at: Option<DateTime<Utc>>,
    succeeded_at: Option<DateTime<Utc>>,
}

fn message_summaries(events: &[TelemetryEvent]) -> HashMap<String, MessageSummary> {
    let mut summaries = HashMap::new();
    for event in events {
        let summary = summaries.entry(event.message_id.clone()).or_default();
        apply_event(summary, event);
    }
    summaries
}

fn apply_event(summary: &mut MessageSummary, event: &TelemetryEvent) {
    match event.event_type {
        TelemetryEventType::Received => summary.received_at = Some(event.occurred_at),
        TelemetryEventType::ProcessingStarted => summary.started_at = Some(event.occurred_at),
        TelemetryEventType::ProcessingSucceeded => summary.succeeded_at = Some(event.occurred_at),
        TelemetryEventType::ProcessingFailed => summary.failed = true,
        TelemetryEventType::Acknowledged => summary.acknowledged = true,
        TelemetryEventType::DuplicateSkipped | TelemetryEventType::AckFailed => {}
    }
}

fn processing_now(summaries: &HashMap<String, MessageSummary>) -> usize {
    summaries
        .values()
        .filter(|summary| summary.started_at.is_some() && !summary.acknowledged && !summary.failed)
        .count()
}

fn average_processing_ms(summaries: &HashMap<String, MessageSummary>) -> f64 {
    let durations = summaries.values().filter_map(|summary| {
        Some((summary.succeeded_at? - summary.started_at?).num_milliseconds() as f64)
    });
    average(durations)
}

fn average_wait_ms(summaries: &HashMap<String, MessageSummary>) -> f64 {
    let durations = summaries.values().filter_map(|summary| {
        Some((summary.started_at? - summary.received_at?).num_milliseconds() as f64)
    });
    average(durations)
}

fn average(values: impl Iterator<Item = f64>) -> f64 {
    let mut count = 0.0;
    let mut total = 0.0;
    for value in values {
        count += 1.0;
        total += value;
    }
    if count == 0.0 {
        return 0.0;
    }
    total / count
}

fn count_type(events: &[TelemetryEvent], event_type: TelemetryEventType) -> usize {
    events
        .iter()
        .filter(|event| event.event_type == event_type)
        .count()
}

fn percentage(count: usize, total: usize) -> f64 {
    if total == 0 {
        return 0.0;
    }
    (count as f64 / total as f64) * 100.0
}

fn throughput_per_minute(events: &[TelemetryEvent], succeeded: usize) -> f64 {
    let unique_minutes = events
        .iter()
        .map(|event| event.occurred_at.timestamp() / 60)
        .collect::<HashSet<_>>()
        .len()
        .max(1);
    succeeded as f64 / unique_minutes as f64
}

#[cfg(test)]
mod tests;
