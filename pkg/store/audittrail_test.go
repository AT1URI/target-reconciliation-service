package store

import (
	"sync"
	"testing"
	"time"
)

func TestRingAuditTrail(t *testing.T) {
	trail := NewRingAuditTrail(3)

	trail.Record(AuditEvent{Actor: "alice", Action: "CREATE", Resource: "res-1", Timestamp: time.Now()})
	trail.Record(AuditEvent{Actor: "bob", Action: "UPDATE", Resource: "res-1", Timestamp: time.Now()})
	if trail.Count() != 2 {
		t.Fatalf("expected count 2, got %d", trail.Count())
	}

	trail.Record(AuditEvent{Actor: "charlie", Action: "DELETE", Resource: "res-2", Timestamp: time.Now()})
	if trail.Count() != 3 {
		t.Fatalf("expected count 3, got %d", trail.Count())
	}

	// 4th event causes ring buffer to evict oldest (capacity 3)
	trail.Record(AuditEvent{Actor: "dave", Action: "CREATE", Resource: "res-3", Timestamp: time.Now()})
	if trail.Count() != 3 {
		t.Fatalf("expected count to stay at capacity 3, got %d", trail.Count())
	}
}

func TestRingAuditTrail_Concurrency(t *testing.T) {
	trail := NewRingAuditTrail(50)
	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			trail.Record(AuditEvent{
				Actor:     "worker",
				Action:    "EXEC",
				Resource:  "res",
				Timestamp: time.Now(),
			})
			_ = trail.Count()
		}(i)
	}

	wg.Wait()
	if trail.Count() != 50 {
		t.Fatalf("expected capped count 50 under concurrent writes, got %d", trail.Count())
	}
}

func TestRingAuditTrail_EvictionOrderAndEventsSnapshot(t *testing.T) {
	trail := NewRingAuditTrail(2)
	trail.Record(AuditEvent{Actor: "a1", Action: "CREATE", Resource: "r1"})
	trail.Record(AuditEvent{Actor: "a2", Action: "UPDATE", Resource: "r2"})
	trail.Record(AuditEvent{Actor: "a3", Action: "DELETE", Resource: "r3"})

	events := trail.Events()
	if len(events) != 2 {
		t.Fatalf("expected 2 events, got %d", len(events))
	}
	if events[0].Actor != "a2" || events[1].Actor != "a3" {
		t.Fatalf("expected [a2, a3], got [%s, %s]", events[0].Actor, events[1].Actor)
	}
	if events[0].Timestamp.IsZero() || events[1].Timestamp.IsZero() {
		t.Fatal("expected zero timestamps to default to UTC now")
	}

	// Mutating returned slice must not mutate trail state
	events[0].Actor = "mutated"
	if trail.Events()[0].Actor != "a2" {
		t.Fatal("expected Events() to return a defensive copy")
	}
}
