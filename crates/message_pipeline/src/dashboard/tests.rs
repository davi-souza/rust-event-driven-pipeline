use super::*;
use crate::domain::QueueMessage;
use crate::telemetry::TelemetryEvent;

#[test]
fn metrics_include_duplicate_skips_and_failures() {
    let message = QueueMessage::new("m-1", "body", "stream");
    let mut events = vec![
        event(TelemetryEventType::Received, &message),
        event(TelemetryEventType::ProcessingStarted, &message),
        event(TelemetryEventType::ProcessingFailed, &message),
    ];
    events.push(event(
        TelemetryEventType::DuplicateSkipped,
        &QueueMessage::new("m-2", "body", "stream"),
    ));

    let metrics = calculate_metrics(&events, MessageApproach::Standalone);

    assert_eq!(metrics.failed, 1);
    assert_eq!(metrics.duplicate_skipped, 1);
    assert_eq!(metrics.failure_percentage, 100.0);
}

#[test]
fn parser_accepts_concatenated_json_events() {
    let first = event(
        TelemetryEventType::Received,
        &QueueMessage::new("m-1", "body", "stream"),
    );
    let second = event(
        TelemetryEventType::ProcessingStarted,
        &QueueMessage::new("m-1", "body", "stream"),
    );
    let content = format!(
        "{}{}",
        serde_json::to_string(&first).expect("first event"),
        serde_json::to_string(&second).expect("second event")
    );

    let events = parse_jsonl_events(&content).expect("parse events");

    assert_eq!(events.len(), 2);
}

fn event(event_type: TelemetryEventType, message: &QueueMessage) -> TelemetryEvent {
    TelemetryEvent::from_message(MessageApproach::Standalone, event_type, message)
}
