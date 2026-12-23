package core

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

var ErrInvalid = errors.New("invalid request")
var ErrDenied = errors.New("operation denied")
var ErrConflict = errors.New("state conflict")
var ErrNotFound = errors.New("not found")

// Identity comes from server-side authentication, never a request body.
type Identity struct {
	Subject string `json:"subject"`
	Role    string `json:"role"`
}
type Cluster struct {
	ID          string    `json:"id"`
	Environment string    `json:"environment"`
	LastSeen    time.Time `json:"lastSeen"`
	Connected   bool      `json:"connected"`
}
type Observation struct {
	Cluster            string    `json:"cluster"`
	Namespace          string    `json:"namespace"`
	Name               string    `json:"name"`
	UID                string    `json:"uid"`
	ResourceVersion    string    `json:"resourceVersion"`
	Image              string    `json:"image"`
	HealthyImage       string    `json:"healthyImage"`
	Container          string    `json:"container"`
	Generation         int64     `json:"generation"`
	ObservedGeneration int64     `json:"observedGeneration"`
	Desired            int32     `json:"desired"`
	Replicas           int32     `json:"replicas"`
	Available          int32     `json:"available"`
	Updated            int32     `json:"updated"`
	OptIn              bool      `json:"optIn"`
	GitOps             bool      `json:"gitops"`
	At                 time.Time `json:"at"`
	ExecutionKey       string    `json:"executionKey,omitempty"`
}

func (o Observation) Key() string { return o.Cluster + "/" + o.Namespace + "/" + o.Name }
func (o Observation) Healthy() bool {
	return o.Desired > 0 && o.Replicas == o.Desired && o.Available >= o.Desired && o.Updated == o.Desired && o.ObservedGeneration >= o.Generation
}

// ParseTargetKey splits a "cluster/namespace/name" formatted target key into its components.
func ParseTargetKey(key string) (cluster, namespace, name string, err error) {
	parts := strings.Split(strings.TrimSpace(key), "/")
	if len(parts) != 3 {
		return "", "", "", fmt.Errorf("%w: target key must follow cluster/namespace/name format", ErrInvalid)
	}
	cluster = strings.TrimSpace(parts[0])
	namespace = strings.TrimSpace(parts[1])
	name = strings.TrimSpace(parts[2])
	if cluster == "" || namespace == "" || name == "" {
		return "", "", "", fmt.Errorf("%w: target key must follow cluster/namespace/name format", ErrInvalid)
	}
	return cluster, namespace, name, nil
}

// TargetMatches checks whether the observation matches the specified cluster, namespace, and name.
func (o Observation) TargetMatches(cluster, namespace, name string) bool {
	return o.Cluster == cluster && o.Namespace == namespace && o.Name == name
}

// Validate checks whether the observation contains non-empty identifiers and non-negative counts.
func (o Observation) Validate() error {
	if strings.TrimSpace(o.Cluster) == "" {
		return fmt.Errorf("%w: observation cluster cannot be empty", ErrInvalid)
	}
	if strings.TrimSpace(o.Namespace) == "" {
		return fmt.Errorf("%w: observation namespace cannot be empty", ErrInvalid)
	}
	if strings.TrimSpace(o.Name) == "" {
		return fmt.Errorf("%w: observation name cannot be empty", ErrInvalid)
	}
	if o.Desired < 0 || o.Replicas < 0 || o.Available < 0 || o.Updated < 0 {
		return fmt.Errorf("%w: replica counts cannot be negative", ErrInvalid)
	}
	return nil
}

type Plan struct {
	Action           string      `json:"action"`
	Reason           string      `json:"reason"`
	Target           Observation `json:"target"`
	Image            string      `json:"image"`
	RequiresApproval bool        `json:"requiresApproval"`
	Verification     string      `json:"verification"`
	Abort            string      `json:"abort"`
}
type Incident struct {
	ID           string    `json:"id"`
	Target       string    `json:"target"`
	State        string    `json:"state"`
	Plan         Plan      `json:"plan"`
	Created      time.Time `json:"created"`
	Updated      time.Time `json:"updated"`
	ApprovedBy   string    `json:"approvedBy,omitempty"`
	ExecutionKey string    `json:"executionKey,omitempty"`
	Deadline     time.Time `json:"deadline,omitempty"`
	Error        string    `json:"error,omitempty"`
}

// IsTerminal returns true if the incident has reached a terminal state.
func (i Incident) IsTerminal() bool {
	switch strings.ToLower(strings.TrimSpace(i.State)) {
	case "resolved", "cancelled", "failed", "rejected", "superseded", "verified", "aborted", "timed_out":
		return true
	default:
		return false
	}
}

// TimeRemaining returns the duration remaining until the incident deadline, or 0 if expired or not set.
func (i Incident) TimeRemaining(now time.Time) time.Duration {
	if i.Deadline.IsZero() || !now.Before(i.Deadline) {
		return 0
	}
	return i.Deadline.Sub(now)
}

type Audit struct {
	Sequence int       `json:"sequence"`
	At       time.Time `json:"at"`
	Actor    string    `json:"actor"`
	Action   string    `json:"action"`
	Resource string    `json:"resource"`
	Result   string    `json:"result"`
}
type Policy struct {
	Namespaces       []string `json:"namespaces"`
	MaxReplicas      int32    `json:"maxReplicas"`
	MaxConcurrent    int      `json:"maxConcurrent"`
	FreshnessSeconds int      `json:"freshnessSeconds"`
	DetectionSeconds int      `json:"detectionSeconds"`
	DryRun           bool     `json:"dryRun"`
	EmergencyStop    bool     `json:"emergencyStop"`
}

func (p Policy) Validate() error {
	if len(p.Namespaces) == 0 || p.MaxReplicas < 1 || p.MaxConcurrent < 1 || p.MaxConcurrent > 10 || p.FreshnessSeconds < 5 || p.FreshnessSeconds > 300 || p.DetectionSeconds < 1 || p.DetectionSeconds > 86400 {
		return fmt.Errorf("%w: invalid safety policy", ErrInvalid)
	}
	seen := make(map[string]bool, len(p.Namespaces))
	for _, n := range p.Namespaces {
		trimmed := strings.TrimSpace(n)
		if trimmed == "" || trimmed == "default" || trimmed == "kube-system" || trimmed == "target-reconciliation-service" {
			return fmt.Errorf("%w: protected namespace", ErrInvalid)
		}
		if seen[trimmed] {
			return fmt.Errorf("%w: duplicate namespace %q", ErrInvalid, trimmed)
		}
		seen[trimmed] = true
	}
	return nil
}
func DefaultPolicy() Policy {
	return Policy{Namespaces: []string{"trs-demo"}, MaxReplicas: 3, MaxConcurrent: 1, FreshnessSeconds: 30, DetectionSeconds: 30, DryRun: true}
}

// AllowsNamespace reports whether the given namespace is allowed under the policy
// and is not a protected system namespace.
func (p Policy) AllowsNamespace(ns string) bool {
	clean := strings.TrimSpace(ns)
	if clean == "" || clean == "default" || clean == "kube-system" || clean == "target-reconciliation-service" {
		return false
	}
	for _, candidate := range p.Namespaces {
		if strings.TrimSpace(candidate) == clean {
			return true
		}
	}
	return false
}

// Summary returns a concise diagnostic string representation of safety policy limits.
func (p Policy) Summary() string {
	return fmt.Sprintf("namespaces=%v, maxReplicas=%d, maxConcurrent=%d, freshness=%ds, detection=%ds, dryRun=%t, emergencyStop=%t",
		p.Namespaces, p.MaxReplicas, p.MaxConcurrent, p.FreshnessSeconds, p.DetectionSeconds, p.DryRun, p.EmergencyStop)
}

// AllowsReplicas reports whether the given replica count is non-negative and within the policy maximum.
func (p Policy) AllowsReplicas(replicas int32) bool {
	return replicas >= 0 && replicas <= p.MaxReplicas
}

type State struct {
	Clusters       map[string]Cluster     `json:"clusters"`
	Observations   map[string]Observation `json:"observations"`
	UnhealthySince map[string]time.Time   `json:"unhealthySince"`
	Incidents      map[string]Incident    `json:"incidents"`
	Audit          []Audit                `json:"audit"`
	Policy         Policy                 `json:"policy"`
}

// ActiveIncidents returns the number of non-terminal incidents currently tracked in state.
func (s State) ActiveIncidents() int {
	var count int
	for _, inc := range s.Incidents {
		if !inc.IsTerminal() {
			count++
		}
	}
	return count
}

func NewState() State {
	return State{Clusters: map[string]Cluster{}, Observations: map[string]Observation{}, UnhealthySince: map[string]time.Time{}, Incidents: map[string]Incident{}, Audit: []Audit{}, Policy: DefaultPolicy()}
}

// Update must be atomic; callback errors roll back all changes. View returns an isolated snapshot.
type Store interface {
	Update(context.Context, func(*State) error) error
	View(context.Context) (State, error)
}
