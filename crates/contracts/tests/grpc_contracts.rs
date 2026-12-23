use contracts::task_cluster::v1::task_service_client::TaskServiceClient;
use contracts::task_cluster::v1::worker_service_client::WorkerServiceClient;
use contracts::task_cluster::v1::{
    EnqueueRequest, TaskEvent, TaskEventType, TaskState, WatchResponse, watch_response,
};
use prost::Message;
use tonic::Code;

const ENQUEUE_GOLDEN: &[u8] = include_bytes!("../examples/enqueue-request.pb");

#[test]
fn protobuf_golden_round_trip_matches_go() {
    let decoded = EnqueueRequest::decode(ENQUEUE_GOLDEN).unwrap();
    assert_eq!(decoded.queue, "default");
    assert_eq!(decoded.kind, "example.blocking");
    assert_eq!(decoded.payload_json, br#"{"duration_ms":5000}"#);
    assert_eq!(decoded.idempotency_key, "console-request-42");

    let mut encoded = Vec::new();
    decoded.encode(&mut encoded).unwrap();
    assert_eq!(encoded, ENQUEUE_GOLDEN);
}

#[test]
fn generated_grpc_clients_are_available() {
    let _: Option<TaskServiceClient<tonic::transport::Channel>> = None;
    let _: Option<WorkerServiceClient<tonic::transport::Channel>> = None;
}

#[test]
fn watch_response_carries_typed_events() {
    let response = WatchResponse {
        message: Some(watch_response::Message::Event(TaskEvent {
            schema_version: 1,
            event_id: "event-1".into(),
            task_id: "task-1".into(),
            event_type: TaskEventType::Succeeded as i32,
            worker_id: "worker-1".into(),
            instance_id: "instance-1".into(),
            attempt: 1,
            occurred_at: "2026-12-19T12:00:05Z".into(),
            payload_json: br#"{"result":{"status":"ok"}}"#.to_vec(),
        })),
    };

    let mut encoded = Vec::new();
    response.encode(&mut encoded).unwrap();
    let decoded = WatchResponse::decode(encoded.as_slice()).unwrap();
    assert_eq!(decoded, response);
}

#[test]
fn grpc_status_codes_match_go() {
    assert_eq!(Code::InvalidArgument as i32, 3);
    assert_eq!(Code::DeadlineExceeded as i32, 4);
    assert_eq!(Code::NotFound as i32, 5);
    assert_eq!(Code::FailedPrecondition as i32, 9);
    assert_eq!(Code::Unavailable as i32, 14);
    assert_eq!(TaskState::Pending as i32, 1);
    assert_eq!(TaskEventType::Requeued as i32, 7);
}
