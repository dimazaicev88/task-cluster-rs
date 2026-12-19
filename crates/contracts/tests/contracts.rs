use contracts::protocol::{
    CancelRequest, TaskEnvelope, TaskEvent, TaskResult, WorkerHeartbeat, WorkerUpdate,
};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

const TASK_SCHEMA: &str = include_str!("../task-envelope-v1.schema.json");
const EVENT_SCHEMA: &str = include_str!("../task-event-v1.schema.json");
const RESULT_SCHEMA: &str = include_str!("../task-result-v1.schema.json");
const CANCEL_SCHEMA: &str = include_str!("../cancel-request-v1.schema.json");
const HEARTBEAT_SCHEMA: &str = include_str!("../worker-heartbeat-v1.schema.json");
const UPDATE_SCHEMA: &str = include_str!("../worker-update-v1.schema.json");
const ECHO_PAYLOAD_SCHEMA: &str = include_str!("../tasks/example-echo-v1.schema.json");
const BLOCKING_PAYLOAD_SCHEMA: &str = include_str!("../tasks/example-blocking-v1.schema.json");

const TASK_GOLDEN: &str = include_str!("../examples/task.json");
const EVENT_GOLDEN: &str = include_str!("../examples/event.json");
const HEARTBEAT_GOLDEN: &str = include_str!("../examples/heartbeat.json");

fn parse_json(source: &str) -> Value {
    serde_json::from_str(source).expect("contract file must contain valid JSON")
}

fn assert_valid(schema: &str, instance: &Value) {
    let schema = parse_json(schema);
    let validator = jsonschema::validator_for(&schema).expect("schema must compile");
    if let Err(error) = validator.validate(instance) {
        panic!("JSON Schema validation failed: {error}\ninstance: {instance}");
    }
}

fn assert_round_trip<T>(golden: &Value)
where
    T: DeserializeOwned + Serialize,
{
    let decoded: T = serde_json::from_value(golden.clone()).expect("golden JSON must deserialize");
    let encoded = serde_json::to_value(decoded).expect("protocol value must serialize");
    assert_eq!(&encoded, golden);
}

fn with_unknown_field(mut value: Value) -> Value {
    value
        .as_object_mut()
        .expect("contract value must be an object")
        .insert("future_optional_field".into(), json!({ "enabled": true }));
    value
}

fn cancel_request() -> Value {
    json!({
        "schema_version": 1,
        "task_id": "019c3f4e-8a42-7c20-a812-6a4d6e4e52b4",
        "requested_at": "2026-12-19T12:00:03Z"
    })
}

fn worker_update() -> Value {
    json!({
        "schema_version": 1,
        "version": "1.2.3",
        "artifact_url": "https://artifacts.example.com/worker-1.2.3",
        "sha256": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        "queue": "default",
        "language": "rust"
    })
}

#[test]
fn examples_validate_against_schemas() {
    let task = parse_json(TASK_GOLDEN);
    let event = parse_json(EVENT_GOLDEN);
    let heartbeat = parse_json(HEARTBEAT_GOLDEN);

    assert_valid(TASK_SCHEMA, &task);
    assert_valid(EVENT_SCHEMA, &event);
    assert_valid(RESULT_SCHEMA, &event["payload"]);
    assert_valid(HEARTBEAT_SCHEMA, &heartbeat);
    assert_valid(CANCEL_SCHEMA, &cancel_request());
    assert_valid(UPDATE_SCHEMA, &worker_update());
}

#[test]
fn example_payloads_validate_against_task_schemas() {
    let task = parse_json(TASK_GOLDEN);
    assert_valid(BLOCKING_PAYLOAD_SCHEMA, &task["payload"]);
    assert_valid(ECHO_PAYLOAD_SCHEMA, &json!({ "text": "hello" }));
}

#[test]
fn rust_serialization_matches_golden_files() {
    assert_round_trip::<TaskEnvelope>(&parse_json(TASK_GOLDEN));
    assert_round_trip::<TaskEvent>(&parse_json(EVENT_GOLDEN));
    assert_round_trip::<WorkerHeartbeat>(&parse_json(HEARTBEAT_GOLDEN));
    assert_round_trip::<TaskResult>(&parse_json(EVENT_GOLDEN)["payload"]);
    assert_round_trip::<CancelRequest>(&cancel_request());
    assert_round_trip::<WorkerUpdate>(&worker_update());
}

#[test]
fn unknown_optional_fields_are_ignored() {
    let task = with_unknown_field(parse_json(TASK_GOLDEN));
    let event = with_unknown_field(parse_json(EVENT_GOLDEN));
    let heartbeat = with_unknown_field(parse_json(HEARTBEAT_GOLDEN));
    let result = with_unknown_field(parse_json(EVENT_GOLDEN)["payload"].clone());
    let cancel = with_unknown_field(cancel_request());
    let update = with_unknown_field(worker_update());

    serde_json::from_value::<TaskEnvelope>(task.clone()).unwrap();
    serde_json::from_value::<TaskEvent>(event.clone()).unwrap();
    serde_json::from_value::<WorkerHeartbeat>(heartbeat.clone()).unwrap();
    serde_json::from_value::<TaskResult>(result.clone()).unwrap();
    serde_json::from_value::<CancelRequest>(cancel.clone()).unwrap();
    serde_json::from_value::<WorkerUpdate>(update.clone()).unwrap();

    assert_valid(TASK_SCHEMA, &task);
    assert_valid(EVENT_SCHEMA, &event);
    assert_valid(HEARTBEAT_SCHEMA, &heartbeat);
    assert_valid(RESULT_SCHEMA, &result);
    assert_valid(CANCEL_SCHEMA, &cancel);
    assert_valid(UPDATE_SCHEMA, &update);
}

#[test]
fn schemas_reject_a_different_protocol_version() {
    let mut task = parse_json(TASK_GOLDEN);
    task["schema_version"] = json!(2);

    let schema = parse_json(TASK_SCHEMA);
    let validator = jsonschema::validator_for(&schema).unwrap();
    assert!(validator.validate(&task).is_err());
}
