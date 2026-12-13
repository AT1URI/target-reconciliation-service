package httpapi

import (
	"testing"
	"time"
)

func TestSystemHealthResponse_AllHealthy(t *testing.T) {
	resp := SystemHealthResponse{
		Status: "SERVING",
		Components: []ComponentStatus{
			{Name: "postgres", Healthy: true, Latency: 5 * time.Millisecond},
			{Name: "redis", Healthy: true, Latency: 2 * time.Millisecond},
		},
		Timestamp: time.Now(),
	}

	if !resp.AllHealthy() {
		t.Fatal("expected AllHealthy to be true when all components are healthy")
	}

	// Degraded
	resp.Components = append(resp.Components, ComponentStatus{
		Name:    "vault",
		Healthy: false,
		Latency: 500 * time.Millisecond,
	})
	if resp.AllHealthy() {
		t.Fatal("expected AllHealthy to be false when one component is unhealthy")
	}

	// Empty components
	empty := SystemHealthResponse{}
	if empty.AllHealthy() {
		t.Fatal("expected AllHealthy to be false for empty component list")
	}
}

func TestSystemHealthResponse_Diagnostics(t *testing.T) {
	resp := SystemHealthResponse{
		Status: "DEGRADED",
		Components: []ComponentStatus{
			{Name: "postgres", Healthy: true, Latency: 12 * time.Millisecond},
			{Name: "redis", Healthy: false, Latency: 250 * time.Millisecond},
			{Name: "clock-skew", Healthy: true, Latency: -5 * time.Millisecond},
			{Name: "vault", Healthy: false, Latency: 90 * time.Millisecond},
		},
	}

	degraded := resp.DegradedComponents()
	if len(degraded) != 2 || degraded[0] != "redis" || degraded[1] != "vault" {
		t.Fatalf("expected degraded [redis vault], got %v", degraded)
	}
	if got := resp.MaxLatency(); got != 250*time.Millisecond {
		t.Fatalf("expected MaxLatency 250ms, got %v", got)
	}

	empty := SystemHealthResponse{}
	if len(empty.DegradedComponents()) != 0 {
		t.Fatalf("expected no degraded components for empty response, got %v", empty.DegradedComponents())
	}
	if empty.MaxLatency() != 0 {
		t.Fatalf("expected MaxLatency 0 for empty response, got %v", empty.MaxLatency())
	}
}
