package taskworker_test

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	taskworker "github.com/dimazaicev88/task-cluster-rs/go/worker-sdk"
	taskclusterv1 "github.com/dimazaicev88/task-cluster-rs/go/worker-sdk/gen/taskcluster/v1"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestGoWorkerEndToEnd(t *testing.T) {
	natsURL := os.Getenv("TEST_NATS_URL")
	grpcAddr := os.Getenv("TEST_SERVER_GRPC_ADDR")
	if natsURL == "" || grpcAddr == "" {
		t.Skip("requires TEST_NATS_URL and TEST_SERVER_GRPC_ADDR")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	conn, err := grpc.DialContext(ctx, grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial gRPC: %v", err)
	}
	defer conn.Close()
	client := taskclusterv1.NewTaskServiceClient(conn)
	accepted, err := client.Enqueue(ctx, &taskclusterv1.EnqueueRequest{
		Queue:          "default",
		Kind:           "example.blocking",
		PayloadJson:    []byte(`{"duration_ms":1}`),
		IdempotencyKey: "go-e2e-" + uuid.NewString(),
	})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	nc, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatalf("connect NATS: %v", err)
	}
	defer nc.Close()
	js, err := nc.JetStream()
	if err != nil {
		t.Fatalf("JetStream: %v", err)
	}
	sub, err := js.PullSubscribe("jobs.submit.default", "WORKERS_DEFAULT")
	if err != nil {
		t.Fatalf("pull subscribe: %v", err)
	}
	messages, err := sub.Fetch(1, nats.MaxWait(5*time.Second))
	if err != nil {
		t.Fatalf("fetch task: %v", err)
	}
	var task taskworker.TaskEnvelope
	if err := json.Unmarshal(messages[0].Data, &task); err != nil {
		t.Fatalf("decode task: %v", err)
	}
	if task.ID != accepted.TaskId {
		t.Fatalf("unexpected task id: %s", task.ID)
	}

	publishGoEvent(t, js, &task, taskworker.TaskStarted, []byte(`{}`))
	publishGoEvent(t, js, &task, taskworker.TaskSucceeded, []byte(`{"result":{"status":"ok"},"duration_ms":5}`))
	if err := messages[0].Ack(); err != nil {
		t.Fatalf("ack task: %v", err)
	}

	for {
		status, err := client.Get(ctx, &taskclusterv1.GetTaskRequest{TaskId: task.ID})
		if err != nil {
			t.Fatalf("get task: %v", err)
		}
		if status.Status == taskclusterv1.TaskState_TASK_STATE_SUCCEEDED {
			if status.ResultJson == nil || *status.ResultJson != `{"status":"ok"}` {
				t.Fatalf("unexpected result: %v", status.ResultJson)
			}
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("task did not complete: %v", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func publishGoEvent(t *testing.T, js nats.JetStreamContext, task *taskworker.TaskEnvelope, eventType taskworker.TaskEventType, payload []byte) {
	t.Helper()
	event := taskworker.TaskEvent{
		SchemaVersion: taskworker.SchemaVersion,
		EventID:       uuid.NewString(),
		TaskID:        task.ID,
		EventType:     eventType,
		WorkerID:      "go-e2e",
		InstanceID:    uuid.NewString(),
		Attempt:       1,
		OccurredAt:    time.Now().UTC().Format(time.RFC3339),
		Payload:       payload,
	}
	data, err := json.Marshal(event)
	if err != nil {
		t.Fatalf("marshal event: %v", err)
	}
	if _, err := js.Publish("tasks.events."+task.ID, data, nats.MsgId(event.EventID)); err != nil {
		t.Fatalf("publish event: %v", err)
	}
}
