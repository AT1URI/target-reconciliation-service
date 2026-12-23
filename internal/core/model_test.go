package core_test

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ATLURI0001/target-reconciliation-service/internal/core"
)

func TestParseTargetKey(t *testing.T) {
	tests := []struct {
		name      string
		input     string
		cluster   string
		namespace string
		target    string
		wantErr   bool
	}{
		{
			name:      "valid key",
			input:     "cluster-alpha/trs-demo/worker-deploy",
			cluster:   "cluster-alpha",
			namespace: "trs-demo",
			target:    "worker-deploy",
			wantErr:   false,
		},
		{
			name:      "valid key with whitespace",
			input:     "  cluster-beta/trs-demo/api-deploy  ",
			cluster:   "cluster-beta",
			namespace: "trs-demo",
			target:    "api-deploy",
			wantErr:   false,
		},
		{
			name:    "missing segment",
			input:   "cluster-alpha/trs-demo",
			wantErr: true,
		},
		{
			name:    "empty segment",
			input:   "cluster-alpha//worker-deploy",
			wantErr: true,
		},
		{
			name:    "whitespace segment",
			input:   "cluster-alpha/   /worker-deploy",
			wantErr: true,
		},
		{
			name:    "too many segments",
			input:   "cluster-alpha/trs-demo/worker/extra",
			wantErr: true,
		},
		{
			name:    "blank input",
			input:   "",
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c, ns, n, err := core.ParseTargetKey(tc.input)
			if (err != nil) != tc.wantErr {
				t.Fatalf("ParseTargetKey(%q) error = %v, wantErr %v", tc.input, err, tc.wantErr)
			}
			if !tc.wantErr {
				if c != tc.cluster || ns != tc.namespace || n != tc.target {
					t.Fatalf("ParseTargetKey(%q) = (%q, %q, %q), want (%q, %q, %q)",
						tc.input, c, ns, n, tc.cluster, tc.namespace, tc.target)
				}
			} else {
				if !errors.Is(err, core.ErrInvalid) {
					t.Fatalf("expected ErrInvalid, got %v", err)
				}
			}
		})
	}
}

func TestObservationTargetMatches(t *testing.T) {
	obs := core.Observation{
		Cluster:   "east-1",
		Namespace: "trs-demo",
		Name:      "web-svc",
	}

	if !obs.TargetMatches("east-1", "trs-demo", "web-svc") {
		t.Fatal("expected TargetMatches to return true for identical components")
	}
	if obs.TargetMatches("west-1", "trs-demo", "web-svc") {
		t.Fatal("expected TargetMatches to return false for mismatched cluster")
	}
	if obs.TargetMatches("east-1", "other", "web-svc") {
		t.Fatal("expected TargetMatches to return false for mismatched namespace")
	}
	if obs.TargetMatches("east-1", "trs-demo", "other") {
		t.Fatal("expected TargetMatches to return false for mismatched name")
	}
}

func TestPersistedIncidentStatesRemainBackwardCompatible(t *testing.T) {
	const preMission2State = `{
		  "clusters": {},
		  "observations": {},
		  "unhealthySince": {},
		  "incidents": {
		    "awaiting": {"id":"awaiting","target":"local/trs-demo/catalog","state":"AwaitingApproval","created":"2026-01-01T00:00:00Z","updated":"2026-01-01T00:00:00Z"},
		    "dry-run": {"id":"dry-run","target":"local/trs-demo/catalog","state":"DryRun","created":"2026-01-01T00:00:00Z","updated":"2026-01-01T00:00:00Z"},
		    "approved": {"id":"approved","target":"local/trs-demo/catalog","state":"Approved","created":"2026-01-01T00:00:00Z","updated":"2026-01-01T00:00:00Z"},
		    "executing": {"id":"executing","target":"local/trs-demo/catalog","state":"Executing","created":"2026-01-01T00:00:00Z","updated":"2026-01-01T00:00:00Z"},
		    "verifying": {"id":"verifying","target":"local/trs-demo/catalog","state":"Verifying","created":"2026-01-01T00:00:00Z","updated":"2026-01-01T00:00:00Z"},
		    "resolved": {"id":"resolved","target":"local/trs-demo/catalog","state":"Resolved","created":"2026-01-01T00:00:00Z","updated":"2026-01-01T00:00:00Z"},
		    "rejected": {"id":"rejected","target":"local/trs-demo/catalog","state":"Rejected","created":"2026-01-01T00:00:00Z","updated":"2026-01-01T00:00:00Z"},
		    "failed": {"id":"failed","target":"local/trs-demo/catalog","state":"Failed","created":"2026-01-01T00:00:00Z","updated":"2026-01-01T00:00:00Z"},
		    "cancelled": {"id":"cancelled","target":"local/trs-demo/catalog","state":"Cancelled","created":"2026-01-01T00:00:00Z","updated":"2026-01-01T00:00:00Z"}
		  },
		  "audit": [],
		  "policy": {"namespaces":["trs-demo"],"maxReplicas":3,"maxConcurrent":1,"freshnessSeconds":30,"detectionSeconds":30,"dryRun":true,"emergencyStop":false}
	}`
	var persisted core.State
	if err := json.Unmarshal([]byte(preMission2State), &persisted); err != nil {
		t.Fatalf("decode pre-Mission-2 state: %v", err)
	}
	wantTerminal := map[string]bool{
		"awaiting": false, "dry-run": false, "approved": false, "executing": false, "verifying": false,
		"resolved": true, "rejected": true, "failed": true, "cancelled": true,
	}
	for id, terminal := range wantTerminal {
		incident, ok := persisted.Incidents[id]
		if !ok {
			t.Fatalf("legacy incident %q missing after decode", id)
		}
		if incident.State == "Superseded" || incident.IsTerminal() != terminal {
			t.Fatalf("legacy incident %q changed classification: state=%q terminal=%t", id, incident.State, incident.IsTerminal())
		}
	}

	persisted.Incidents["superseded"] = core.Incident{ID: "superseded", State: "Superseded"}
	encoded, err := json.Marshal(persisted)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(encoded), `"state":"Superseded"`) {
		t.Fatal("Superseded state was not serialized")
	}
	var roundTrip core.State
	if err := json.Unmarshal(encoded, &roundTrip); err != nil {
		t.Fatalf("decode Superseded state: %v", err)
	}
	if got := roundTrip.Incidents["superseded"]; got.State != "Superseded" || !got.IsTerminal() {
		t.Fatalf("Superseded round trip = %+v", got)
	}
}

func TestIncidentIsTerminalAndTimeRemaining(t *testing.T) {
	terminalStates := []string{
		"verified", "aborted", "timed_out", "rejected",
		"Resolved", "Cancelled", "Failed", "Rejected", "Superseded",
		" resolved ", "FAILED",
	}
	for _, st := range terminalStates {
		inc := core.Incident{State: st}
		if !inc.IsTerminal() {
			t.Fatalf("state %q should be terminal", st)
		}
	}

	activeStates := []string{"detected", "pending_approval", "approved", "reconciling", "Executing", "Verifying", "AwaitingApproval"}
	for _, st := range activeStates {
		inc := core.Incident{State: st}
		if inc.IsTerminal() {
			t.Fatalf("state %q should not be terminal", st)
		}
	}

	now := time.Now()
	// Zero deadline
	incNoDeadline := core.Incident{}
	if rem := incNoDeadline.TimeRemaining(now); rem != 0 {
		t.Fatalf("expected 0 for zero deadline, got %v", rem)
	}

	// Future deadline
	incFuture := core.Incident{Deadline: now.Add(45 * time.Second)}
	if rem := incFuture.TimeRemaining(now); rem != 45*time.Second {
		t.Fatalf("expected 45s, got %v", rem)
	}

	// Past deadline
	incPast := core.Incident{Deadline: now.Add(-10 * time.Second)}
	if rem := incPast.TimeRemaining(now); rem != 0 {
		t.Fatalf("expected 0 for expired deadline, got %v", rem)
	}
}

func TestPolicySummary(t *testing.T) {
	p := core.DefaultPolicy()
	summary := p.Summary()

	if !strings.Contains(summary, "namespaces=[trs-demo]") {
		t.Fatalf("expected namespaces in summary, got %q", summary)
	}
	if !strings.Contains(summary, "maxReplicas=3") {
		t.Fatalf("expected maxReplicas in summary, got %q", summary)
	}
	if !strings.Contains(summary, "dryRun=true") {
		t.Fatalf("expected dryRun in summary, got %q", summary)
	}
}

func TestPolicyValidateGuards(t *testing.T) {
	p := core.DefaultPolicy()
	p.Namespaces = []string{"   "}
	if err := p.Validate(); err == nil {
		t.Fatal("expected Validate to reject whitespace-only namespace")
	}

	p.Namespaces = []string{" kube-system "}
	if err := p.Validate(); err == nil {
		t.Fatal("expected Validate to reject padded protected namespace")
	}

	p.Namespaces = []string{"trs-demo", "trs-demo"}
	if err := p.Validate(); err == nil {
		t.Fatal("expected Validate to reject duplicate namespaces")
	}
}

func TestPolicyAllowsNamespace(t *testing.T) {
	p := core.Policy{
		Namespaces: []string{"trs-demo", "staging"},
	}

	// Allowed namespaces with and without whitespace
	if !p.AllowsNamespace("trs-demo") {
		t.Fatal("expected trs-demo to be allowed")
	}
	if !p.AllowsNamespace("  trs-demo  ") {
		t.Fatal("expected padded trs-demo to be allowed")
	}
	if !p.AllowsNamespace("staging") {
		t.Fatal("expected staging to be allowed")
	}

	// Disallowed namespaces
	if p.AllowsNamespace("production") {
		t.Fatal("expected unconfigured production to be disallowed")
	}
	if p.AllowsNamespace("") {
		t.Fatal("expected empty namespace to be disallowed")
	}
	if p.AllowsNamespace("   ") {
		t.Fatal("expected whitespace namespace to be disallowed")
	}

	// Protected namespaces must always be rejected even if configured
	pProt := core.Policy{
		Namespaces: []string{"kube-system", "default", "target-reconciliation-service"},
	}
	if pProt.AllowsNamespace("kube-system") {
		t.Fatal("expected kube-system to be rejected")
	}
	if pProt.AllowsNamespace("default") {
		t.Fatal("expected default to be rejected")
	}
	if pProt.AllowsNamespace("target-reconciliation-service") {
		t.Fatal("expected target-reconciliation-service to be rejected")
	}
}

func TestObservationValidate(t *testing.T) {
	valid := core.Observation{
		Cluster:   "west-1",
		Namespace: "trs-demo",
		Name:      "web",
		Desired:   2,
		Replicas:  2,
		Available: 2,
		Updated:   2,
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("expected valid observation to pass, got %v", err)
	}

	invalidCases := []struct {
		name string
		obs  core.Observation
	}{
		{"empty cluster", core.Observation{Cluster: "", Namespace: "demo", Name: "app"}},
		{"whitespace cluster", core.Observation{Cluster: "   ", Namespace: "demo", Name: "app"}},
		{"empty namespace", core.Observation{Cluster: "west-1", Namespace: "", Name: "app"}},
		{"empty name", core.Observation{Cluster: "west-1", Namespace: "demo", Name: ""}},
		{"negative desired", core.Observation{Cluster: "west-1", Namespace: "demo", Name: "app", Desired: -1}},
		{"negative replicas", core.Observation{Cluster: "west-1", Namespace: "demo", Name: "app", Replicas: -2}},
		{"negative available", core.Observation{Cluster: "west-1", Namespace: "demo", Name: "app", Available: -1}},
		{"negative updated", core.Observation{Cluster: "west-1", Namespace: "demo", Name: "app", Updated: -1}},
	}
	for _, tc := range invalidCases {
		if err := tc.obs.Validate(); err == nil {
			t.Errorf("expected error for case %q, got nil", tc.name)
		}
	}
}

func TestPolicyAllowsReplicas(t *testing.T) {
	p := core.Policy{MaxReplicas: 5}
	if !p.AllowsReplicas(0) {
		t.Error("expected 0 replicas to be allowed")
	}
	if !p.AllowsReplicas(5) {
		t.Error("expected 5 replicas to be allowed")
	}
	if p.AllowsReplicas(6) {
		t.Error("expected 6 replicas to exceed max")
	}
	if p.AllowsReplicas(-1) {
		t.Error("expected negative replicas to be disallowed")
	}
}

func TestStateActiveIncidents(t *testing.T) {
	st := core.NewState()
	if st.ActiveIncidents() != 0 {
		t.Fatalf("expected 0 active incidents initially, got %d", st.ActiveIncidents())
	}

	st.Incidents["inc-1"] = core.Incident{ID: "inc-1", State: "pending_approval"}
	st.Incidents["inc-2"] = core.Incident{ID: "inc-2", State: "resolved"}
	st.Incidents["inc-3"] = core.Incident{ID: "inc-3", State: "reconciling"}
	st.Incidents["inc-4"] = core.Incident{ID: "inc-4", State: "cancelled"}
	st.Incidents["inc-5"] = core.Incident{ID: "inc-5", State: "Superseded"}

	if active := st.ActiveIncidents(); active != 2 {
		t.Fatalf("expected 2 active incidents, got %d", active)
	}
}
