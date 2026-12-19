// Package taskworker provides the Go worker SDK for the task platform.
//
// Типы протокола реализованы в Этапе 2, runtime воркера — в Этапе 6.
// Контракты и поведение должны совпадать с Rust SDK (crates/worker-sdk), см. plan.md, раздел 11.
//
//go:generate protoc -I ../../crates/contracts/proto/taskcluster/v1 --go_out=paths=source_relative:gen/taskcluster/v1 --go-grpc_out=paths=source_relative:gen/taskcluster/v1 ../../crates/contracts/proto/taskcluster/v1/task_service.proto ../../crates/contracts/proto/taskcluster/v1/worker_service.proto
package taskworker
