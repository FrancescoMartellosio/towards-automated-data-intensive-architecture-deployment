// Package analyticsservice implements the AnalyticsService gRPC interface using
// PostgreSQL materialised views as the execution substrate. See ANALYTICS_SERVICE.md
// for a full architectural description.
//
// File layout:
//
//	server.go   — AnalyticsServiceServer types, constructor, gRPC handlers
//	pipeline.go — startPipeline: DDL setup and goroutine launch
//	schema.go   — source table DDL, field type mapping, coerceField
//	views.go    — materialised view creation and step query builder
//	refresh.go  — scheduled and trigger-based refresh loops
//	state.go    — MapToState upsert logic (applyStateSink)
//	sources.go  — Kafka and Redis source consumers
//	sinks.go    — Kafka and Redis sink producers
//	expr.go     — Expression proto -> PostgreSQL SQL translation
//	schedule.go — schedule parsing, tumbling window expression builder
//	plan.go     — Plan RPC: physical plan description without execution
//	util.go     — graph helpers, name sanitisation
package analyticsservice
