package taskworker_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	taskworker "github.com/dimazaicev88/task-cluster-rs/go/worker-sdk"
)

func goldenPath(name string) string {
	return filepath.Join("..", "..", "crates", "contracts", "examples", name)
}

func readGolden(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(goldenPath(name))
	if err != nil {
		t.Fatalf("read golden %s: %v", name, err)
	}
	return data
}

func assertGoldenRoundTrip[T any](t *testing.T, name string, target *T) {
	t.Helper()
	golden := readGolden(t, name)
	if err := json.Unmarshal(golden, target); err != nil {
		t.Fatalf("unmarshal %s: %v", name, err)
	}
	encoded, err := json.Marshal(target)
	if err != nil {
		t.Fatalf("marshal %s: %v", name, err)
	}

	var expectedValue, actualValue any
	if err := json.Unmarshal(golden, &expectedValue); err != nil {
		t.Fatalf("decode expected %s: %v", name, err)
	}
	if err := json.Unmarshal(encoded, &actualValue); err != nil {
		t.Fatalf("decode actual %s: %v", name, err)
	}
	if !reflect.DeepEqual(actualValue, expectedValue) {
		t.Fatalf("round trip mismatch for %s:\nexpected: %s\nactual:   %s", name, golden, encoded)
	}
}

func withUnknownField(t *testing.T, name string) []byte {
	t.Helper()
	var value map[string]any
	if err := json.Unmarshal(readGolden(t, name), &value); err != nil {
		t.Fatalf("decode %s: %v", name, err)
	}
	value["future_optional_field"] = map[string]any{"enabled": true}
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("encode %s with unknown field: %v", name, err)
	}
	return encoded
}

func assertUnknownFieldIgnored[T any](t *testing.T, name string, target *T) {
	t.Helper()
	if err := json.Unmarshal(withUnknownField(t, name), target); err != nil {
		t.Fatalf("unknown optional field broke %s: %v", name, err)
	}
}

func TestGoldenJSONRoundTrips(t *testing.T) {
	assertGoldenRoundTrip(t, "task.json", new(taskworker.TaskEnvelope))
	assertGoldenRoundTrip(t, "event.json", new(taskworker.TaskEvent))
	assertGoldenRoundTrip(t, "task-result.json", new(taskworker.TaskResult))
	assertGoldenRoundTrip(t, "cancel-request.json", new(taskworker.CancelRequest))
	assertGoldenRoundTrip(t, "heartbeat.json", new(taskworker.WorkerHeartbeat))
	assertGoldenRoundTrip(t, "worker-update.json", new(taskworker.WorkerUpdate))
}

func TestUnknownOptionalFieldsAreIgnored(t *testing.T) {
	assertUnknownFieldIgnored(t, "task.json", new(taskworker.TaskEnvelope))
	assertUnknownFieldIgnored(t, "event.json", new(taskworker.TaskEvent))
	assertUnknownFieldIgnored(t, "task-result.json", new(taskworker.TaskResult))
	assertUnknownFieldIgnored(t, "cancel-request.json", new(taskworker.CancelRequest))
	assertUnknownFieldIgnored(t, "heartbeat.json", new(taskworker.WorkerHeartbeat))
	assertUnknownFieldIgnored(t, "worker-update.json", new(taskworker.WorkerUpdate))
}
