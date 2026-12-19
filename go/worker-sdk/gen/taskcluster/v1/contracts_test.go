package taskclusterv1_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	taskclusterv1 "github.com/dimazaicev88/task-cluster-rs/go/worker-sdk/gen/taskcluster/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

func readEnqueueGolden(t *testing.T) []byte {
	t.Helper()
	path := filepath.Join("..", "..", "..", "..", "..", "crates", "contracts", "examples", "enqueue-request.pb")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read protobuf golden: %v", err)
	}
	return data
}

func TestProtobufGoldenRoundTripMatchesRust(t *testing.T) {
	golden := readEnqueueGolden(t)
	var request taskclusterv1.EnqueueRequest
	if err := proto.Unmarshal(golden, &request); err != nil {
		t.Fatalf("unmarshal protobuf golden: %v", err)
	}
	if request.Queue != "default" || request.Kind != "example.blocking" {
		t.Fatalf("unexpected request: %+v", &request)
	}
	if string(request.PayloadJson) != `{"duration_ms":5000}` {
		t.Fatalf("unexpected payload: %s", request.PayloadJson)
	}
	if request.IdempotencyKey != "console-request-42" {
		t.Fatalf("unexpected idempotency key: %s", request.IdempotencyKey)
	}

	encoded, err := (proto.MarshalOptions{Deterministic: true}).Marshal(&request)
	if err != nil {
		t.Fatalf("marshal protobuf golden: %v", err)
	}
	if !bytes.Equal(encoded, golden) {
		t.Fatalf("protobuf round trip mismatch:\nexpected: %x\nactual:   %x", golden, encoded)
	}
}

func TestGeneratedRPCNames(t *testing.T) {
	if taskclusterv1.TaskService_Enqueue_FullMethodName != "/taskcluster.v1.TaskService/Enqueue" {
		t.Fatal("unexpected Enqueue RPC name")
	}
	if taskclusterv1.TaskService_Watch_FullMethodName != "/taskcluster.v1.TaskService/Watch" {
		t.Fatal("unexpected Watch RPC name")
	}
	if taskclusterv1.WorkerService_UpdateWorkers_FullMethodName != "/taskcluster.v1.WorkerService/UpdateWorkers" {
		t.Fatal("unexpected UpdateWorkers RPC name")
	}
}

func TestWatchResponseCarriesTypedEvents(t *testing.T) {
	response := &taskclusterv1.WatchResponse{
		Message: &taskclusterv1.WatchResponse_Event{
			Event: &taskclusterv1.TaskEvent{
				SchemaVersion: 1,
				EventId:       "event-1",
				TaskId:        "task-1",
				EventType:     taskclusterv1.TaskEventType_TASK_EVENT_TYPE_SUCCEEDED,
				WorkerId:      "worker-1",
				InstanceId:    "instance-1",
				Attempt:       1,
				OccurredAt:    "2026-12-19T12:00:05Z",
				PayloadJson:   []byte(`{"result":{"status":"ok"}}`),
			},
		},
	}
	encoded, err := proto.Marshal(response)
	if err != nil {
		t.Fatalf("marshal WatchResponse: %v", err)
	}
	var decoded taskclusterv1.WatchResponse
	if err := proto.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("unmarshal WatchResponse: %v", err)
	}
	if !proto.Equal(response, &decoded) {
		t.Fatalf("WatchResponse round trip mismatch")
	}
}

func TestGRPCStatusCodesMatchRust(t *testing.T) {
	if codes.InvalidArgument != codes.Code(3) ||
		codes.DeadlineExceeded != codes.Code(4) ||
		codes.NotFound != codes.Code(5) ||
		codes.FailedPrecondition != codes.Code(9) ||
		codes.Unavailable != codes.Code(14) {
		t.Fatal("gRPC status code mismatch")
	}
	if taskclusterv1.TaskState_TASK_STATE_PENDING != 1 {
		t.Fatal("task state value mismatch")
	}
}
