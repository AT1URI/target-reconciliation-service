package store

import (
	"sync"
	"time"
)

// AuditEvent records administrative state modifications.
type AuditEvent struct {
	Timestamp time.Time `json:"timestamp"`
	Actor     string    `json:"actor"`
	Action    string    `json:"action"`
	Resource  string    `json:"resource"`
}

// RingAuditTrail maintains a fixed-capacity in-memory audit log.
type RingAuditTrail struct {
	mu       sync.RWMutex
	capacity int
	events   []AuditEvent
}

// NewRingAuditTrail creates a RingAuditTrail with maximum event retention.
func NewRingAuditTrail(capacity int) *RingAuditTrail {
	if capacity <= 0 {
		capacity = 100
	}
	return &RingAuditTrail{
		capacity: capacity,
		events:   make([]AuditEvent, 0, capacity),
	}
}

// Record appends an audit entry, shifting in place when capacity is exceeded
// so evicted entries do not leak in the underlying backing array.
func (r *RingAuditTrail) Record(event AuditEvent) {
	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now().UTC()
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if len(r.events) >= r.capacity {
		copy(r.events, r.events[1:])
		r.events[len(r.events)-1] = event
		return
	}
	r.events = append(r.events, event)
}

// Count returns the number of currently retained audit events.
func (r *RingAuditTrail) Count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.events)
}

// Events returns a defensive copy of retained audit events in insertion order.
func (r *RingAuditTrail) Events() []AuditEvent {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]AuditEvent, len(r.events))
	copy(out, r.events)
	return out
}
