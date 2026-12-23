package core_test

import (
	"context"
	"errors"
	"fmt"
	"github.com/ATLURI0001/target-reconciliation-service/internal/core"
	"github.com/ATLURI0001/target-reconciliation-service/internal/store"
	"strings"
	"testing"
	"time"
)

var ctx = context.Background()
var operator = core.Identity{Subject: "test-operator", Role: "operator"}

func fixture(t *testing.T) (*core.Service, *time.Time, core.Observation) {
	t.Helper()
	s := core.NewService(store.NewMemory())
	now := time.Date(2026, 11, 11, 0, 0, 0, 0, time.UTC)
	s.Now = func() time.Time { return now }
	if e := s.Register(ctx, operator, core.Cluster{ID: "local", Environment: "test"}); e != nil {
		t.Fatal(e)
	}
	p := core.DefaultPolicy()
	p.DetectionSeconds = 5
	if e := s.SetPolicy(ctx, operator, p); e != nil {
		t.Fatal(e)
	}
	o := core.Observation{Cluster: "local", Namespace: "trs-demo", Name: "catalog", UID: "uid", ResourceVersion: "1", Image: "bad:v2", HealthyImage: "example/catalog@sha256:" + strings.Repeat("a", 64), Container: "catalog", Generation: 2, ObservedGeneration: 2, Desired: 2, Replicas: 2, OptIn: true}
	return s, &now, o
}
func detect(t *testing.T, s *core.Service, now *time.Time, o core.Observation) core.Incident {
	t.Helper()
	if e := s.Observe(ctx, o); e != nil {
		t.Fatal(e)
	}
	*now = now.Add(6 * time.Second)
	if e := s.Observe(ctx, o); e != nil {
		t.Fatal(e)
	}
	st, e := s.Store.View(ctx)
	if e != nil {
		t.Fatal(e)
	}
	for _, i := range st.Incidents {
		return i
	}
	t.Fatal("no incident")
	return core.Incident{}
}
func TestApprovedRecoveryLifecycle(t *testing.T) {
	s, now, o := fixture(t)
	i := detect(t, s, now, o)
	if i.State != "AwaitingApproval" {
		t.Fatal(i.State)
	}
	if e := s.Approve(ctx, core.Identity{Subject: "reader", Role: "viewer"}, i.ID); !errors.Is(e, core.ErrDenied) {
		t.Fatal(e)
	}
	if e := s.Approve(ctx, operator, i.ID); e != nil {
		t.Fatal(e)
	}
	if v, e := s.Claim(ctx, o.Key()); e != nil || v != nil {
		t.Fatalf("dry run claimed: %v %v", v, e)
	}
	p := core.DefaultPolicy()
	p.DryRun = false
	p.DetectionSeconds = 5
	if e := s.SetPolicy(ctx, operator, p); e != nil {
		t.Fatal(e)
	}
	if e := s.Approve(ctx, operator, i.ID); e != nil {
		t.Fatal(e)
	}
	claim, e := s.Claim(ctx, o.Key())
	if e != nil || claim == nil {
		t.Fatalf("claim %v %v", claim, e)
	}
	restarted := core.NewService(s.Store)
	restarted.Now = s.Now
	again, e := restarted.Claim(ctx, o.Key())
	if e != nil || again.ExecutionKey != claim.ExecutionKey {
		t.Fatal("replay changed key", e)
	}
	if e = s.MarkVerifying(ctx, i.ID); e != nil {
		t.Fatal(e)
	}
	o.Image = i.Plan.Image
	o.Generation = 3
	o.ObservedGeneration = 3
	o.Available = 2
	o.Updated = 2
	if e = s.Observe(ctx, o); e != nil {
		t.Fatal(e)
	}
	st, _ := s.Store.View(ctx)
	if st.Incidents[i.ID].State != "Verifying" {
		t.Fatal("unattributed success accepted")
	}
	o.ExecutionKey = claim.ExecutionKey
	if e = s.Observe(ctx, o); e != nil {
		t.Fatal(e)
	}
	st, _ = s.Store.View(ctx)
	if st.Incidents[i.ID].State != "Resolved" {
		t.Fatal(st.Incidents[i.ID])
	}
	if e = s.Approve(ctx, operator, i.ID); !errors.Is(e, core.ErrConflict) {
		t.Fatal("terminal transition", e)
	}
	denied := false
	for _, a := range st.Audit {
		if a.Actor == "reader" && a.Result == "denied" {
			denied = true
		}
	}
	if !denied {
		t.Fatal("denial not audited")
	}
}

func TestRecoverySupersedesPendingProposals(t *testing.T) {
	for _, tc := range []struct {
		name       string
		approve    bool
		dryRun     bool
		wantBefore string
	}{
		{name: "awaiting approval", wantBefore: "AwaitingApproval"},
		{name: "dry run", approve: true, dryRun: true, wantBefore: "DryRun"},
		{name: "approved before claim", approve: true, wantBefore: "Approved"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, now, o := fixture(t)
			i := detect(t, s, now, o)
			if tc.approve {
				policy := core.DefaultPolicy()
				policy.DryRun = tc.dryRun
				policy.DetectionSeconds = 5
				if err := s.SetPolicy(ctx, operator, policy); err != nil {
					t.Fatal(err)
				}
				if err := s.Approve(ctx, operator, i.ID); err != nil {
					t.Fatal(err)
				}
				state, err := s.Store.View(ctx)
				if err != nil {
					t.Fatal(err)
				}
				i = state.Incidents[i.ID]
			}
			if i.State != tc.wantBefore {
				t.Fatalf("state before recovery = %q, want %q", i.State, tc.wantBefore)
			}

			o.Available = o.Desired
			o.Updated = o.Desired
			if err := s.Observe(ctx, o); err != nil {
				t.Fatal(err)
			}
			*now = now.Add(time.Second)
			if err := s.Observe(ctx, o); err != nil {
				t.Fatal(err)
			}

			state, err := s.Store.View(ctx)
			if err != nil {
				t.Fatal(err)
			}
			superseded := state.Incidents[i.ID]
			if superseded.State != "Superseded" || !superseded.IsTerminal() || !strings.Contains(superseded.Error, "recovered") {
				t.Fatalf("recovery did not terminalize proposal: %+v", superseded)
			}
			if state.ActiveIncidents() != 0 {
				t.Fatalf("superseded incident counted as active: %d", state.ActiveIncidents())
			}
			if err := s.Approve(ctx, operator, i.ID); !errors.Is(err, core.ErrConflict) {
				t.Fatalf("approval after recovery = %v, want conflict", err)
			}
			claim, err := s.Claim(ctx, o.Key())
			if err != nil || claim != nil {
				t.Fatalf("recovered proposal claimed: %+v, %v", claim, err)
			}
			supersedeEvents := 0
			executionEvents := 0
			for _, entry := range state.Audit {
				if entry.Resource == i.ID && entry.Action == "incident.supersede" {
					supersedeEvents++
				}
				if entry.Resource == i.ID && entry.Action == "incident.execute" {
					executionEvents++
				}
			}
			if supersedeEvents != 1 || executionEvents != 0 {
				t.Fatalf("audit supersede=%d execute=%d", supersedeEvents, executionEvents)
			}
		})
	}
}

func TestApprovalCommitsBeforeRecovery(t *testing.T) {
	s, now, o := fixture(t)
	i := detect(t, s, now, o)
	policy := core.DefaultPolicy()
	policy.DryRun = false
	policy.DetectionSeconds = 5
	if err := s.SetPolicy(ctx, operator, policy); err != nil {
		t.Fatal(err)
	}
	if err := s.Approve(ctx, operator, i.ID); err != nil {
		t.Fatal(err)
	}

	o.Available = o.Desired
	o.Updated = o.Desired
	if err := s.Observe(ctx, o); err != nil {
		t.Fatal(err)
	}
	state, err := s.Store.View(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := state.Incidents[i.ID].State; got != "Superseded" {
		t.Fatalf("final state = %q, want Superseded", got)
	}
	approvedAt, supersededAt := 0, 0
	for _, entry := range state.Audit {
		if entry.Resource != i.ID {
			continue
		}
		switch {
		case entry.Action == "incident.approve" && entry.Result == "Approved":
			approvedAt = entry.Sequence
		case entry.Action == "incident.supersede":
			supersededAt = entry.Sequence
		}
	}
	if approvedAt == 0 || supersededAt <= approvedAt {
		t.Fatalf("audit order approval=%d supersession=%d", approvedAt, supersededAt)
	}
}

func TestRecoveryCommitsBeforeApproval(t *testing.T) {
	s, now, o := fixture(t)
	i := detect(t, s, now, o)
	o.Available = o.Desired
	o.Updated = o.Desired
	if err := s.Observe(ctx, o); err != nil {
		t.Fatal(err)
	}
	before, err := s.Store.View(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if before.Incidents[i.ID].State != "Superseded" {
		t.Fatalf("recovery state = %q, want Superseded", before.Incidents[i.ID].State)
	}
	if err := s.Approve(ctx, operator, i.ID); !errors.Is(err, core.ErrConflict) {
		t.Fatalf("approval after recovery = %v, want conflict", err)
	}
	*now = now.Add(time.Second)
	if err := s.Observe(ctx, o); err != nil {
		t.Fatal(err)
	}
	after, err := s.Store.View(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if after.Incidents[i.ID] != before.Incidents[i.ID] {
		t.Fatalf("incident changed after rejected approval/repeated recovery: before=%+v after=%+v", before.Incidents[i.ID], after.Incidents[i.ID])
	}
	supersessions, approvals := 0, 0
	for _, entry := range after.Audit {
		if entry.Resource != i.ID {
			continue
		}
		if entry.Action == "incident.supersede" {
			supersessions++
		}
		if entry.Action == "incident.approve" {
			approvals++
		}
	}
	if supersessions != 1 || approvals != 0 {
		t.Fatalf("audit supersessions=%d approval attempts=%d", supersessions, approvals)
	}
}

func TestIncidentRetentionPrunesOldestSupersededOnly(t *testing.T) {
	s, now, o := fixture(t)
	if err := s.Store.Update(ctx, func(state *core.State) error {
		state.Incidents["oldest"] = core.Incident{ID: "oldest", Target: "old-target", State: "Superseded", Created: now.Add(-time.Hour)}
		for n := 1; n < 9999; n++ {
			id := fmt.Sprintf("superseded-%04d", n)
			state.Incidents[id] = core.Incident{ID: id, Target: "old-target", State: "Superseded", Created: now.Add(-time.Minute)}
		}
		state.Incidents["active"] = core.Incident{ID: "active", Target: "old-target", State: "AwaitingApproval", Created: now.Add(-time.Hour)}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	detect(t, s, now, o)
	state, err := s.Store.View(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Incidents) != 10000 {
		t.Fatalf("incident count = %d, want 10000", len(state.Incidents))
	}
	if _, ok := state.Incidents["oldest"]; ok {
		t.Fatal("oldest superseded incident was retained")
	}
	if state.Incidents["active"].State != "AwaitingApproval" {
		t.Fatal("active incident was pruned")
	}
	pruned := 0
	for _, entry := range state.Audit {
		if entry.Action == "incident.prune" {
			pruned++
			if entry.Resource != "oldest" || !strings.Contains(entry.Result, "old-target") {
				t.Fatalf("incorrect prune audit: %+v", entry)
			}
		}
	}
	if pruned != 1 {
		t.Fatalf("prune audit count = %d, want 1", pruned)
	}
}

func TestIncidentCapacityWithoutSupersededIncidentRollsBack(t *testing.T) {
	s, now, o := fixture(t)
	if err := s.Store.Update(ctx, func(state *core.State) error {
		for n := 0; n < 10000; n++ {
			id := fmt.Sprintf("active-%05d", n)
			state.Incidents[id] = core.Incident{ID: id, Target: "other-target", State: "AwaitingApproval", Created: *now}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Observe(ctx, o); err != nil {
		t.Fatal(err)
	}
	before, err := s.Store.View(ctx)
	if err != nil {
		t.Fatal(err)
	}
	*now = now.Add(6 * time.Second)
	if err := s.Observe(ctx, o); err == nil || !strings.Contains(err.Error(), "incident retention limit reached") {
		t.Fatalf("capacity error = %v", err)
	}
	after, err := s.Store.View(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(after.Incidents) != 10000 || len(after.Audit) != len(before.Audit) {
		t.Fatalf("failed admission changed incidents/audit: incidents=%d audit=%d", len(after.Incidents), len(after.Audit))
	}
	if _, ok := after.Incidents["active-00000"]; !ok {
		t.Fatal("active incident was removed at capacity")
	}
	if after.Observations[o.Key()].At != before.Observations[o.Key()].At ||
		after.UnhealthySince[o.Key()] != before.UnhealthySince[o.Key()] {
		t.Fatal("failed admission committed partial observation state")
	}
}

type failAfterCallbackStore struct {
	core.Store
	failNext error
}

func (s *failAfterCallbackStore) Update(ctx context.Context, fn func(*core.State) error) error {
	if s.failNext == nil {
		return s.Store.Update(ctx, fn)
	}
	failure := s.failNext
	s.failNext = nil
	return s.Store.Update(ctx, func(state *core.State) error {
		if err := fn(state); err != nil {
			return err
		}
		return failure
	})
}

func TestPruningAndAuditRollbackWhenStoreUpdateFails(t *testing.T) {
	s, now, o := fixture(t)
	base := s.Store
	failureStore := &failAfterCallbackStore{Store: base}
	s.Store = failureStore
	if err := s.Store.Update(ctx, func(state *core.State) error {
		state.Incidents["rollback-candidate"] = core.Incident{ID: "rollback-candidate", Target: "old-target", State: "Superseded", Created: now.Add(-time.Hour)}
		for n := 1; n < 10000; n++ {
			id := fmt.Sprintf("active-%05d", n)
			state.Incidents[id] = core.Incident{ID: id, Target: "old-target", State: "AwaitingApproval", Created: *now}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Observe(ctx, o); err != nil {
		t.Fatal(err)
	}
	before, err := s.Store.View(ctx)
	if err != nil {
		t.Fatal(err)
	}
	failureStore.failNext = errors.New("injected persistence failure")
	*now = now.Add(6 * time.Second)
	if err := s.Observe(ctx, o); err == nil || !strings.Contains(err.Error(), "injected persistence failure") {
		t.Fatalf("injected failure = %v", err)
	}
	after, err := s.Store.View(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(after.Incidents) != len(before.Incidents) || len(after.Audit) != len(before.Audit) {
		t.Fatalf("failed commit partially persisted prune/audit: incidents %d->%d audit %d->%d",
			len(before.Incidents), len(after.Incidents), len(before.Audit), len(after.Audit))
	}
	if _, ok := after.Incidents["rollback-candidate"]; !ok {
		t.Fatal("pruned candidate was lost after failed update")
	}
}

func TestPolicyFences(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*core.Observation)
	}{
		{"protected", func(o *core.Observation) { o.Namespace = "kube-system" }}, {"not-opted-in", func(o *core.Observation) { o.OptIn = false }}, {"gitops", func(o *core.Observation) { o.GitOps = true }}, {"blast-radius", func(o *core.Observation) { o.Desired = 4 }}, {"mutable-image", func(o *core.Observation) { o.HealthyImage = "catalog:latest" }}, {"ordinary-healing", func(o *core.Observation) { o.Image = o.HealthyImage }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, now, o := fixture(t)
			tc.change(&o)
			i := detect(t, s, now, o)
			if i.State != "Rejected" {
				t.Fatal(i)
			}
			if c, e := s.Claim(ctx, o.Key()); e != nil || c != nil {
				t.Fatal("unsafe claim", c, e)
			}
		})
	}
}
func TestFreshnessAndEmergencyStop(t *testing.T) {
	s, now, o := fixture(t)
	i := detect(t, s, now, o)
	*now = now.Add(31 * time.Second)
	if e := s.Approve(ctx, operator, i.ID); !errors.Is(e, core.ErrDenied) {
		t.Fatal("stale approval", e)
	}
	if e := s.Observe(ctx, o); e != nil {
		t.Fatal(e)
	}
	p := core.DefaultPolicy()
	p.DryRun = false
	p.EmergencyStop = true
	if e := s.SetPolicy(ctx, operator, p); e != nil {
		t.Fatal(e)
	}
	if e := s.Approve(ctx, operator, i.ID); !errors.Is(e, core.ErrDenied) {
		t.Fatal("stop ignored", e)
	}
}
func TestTimeoutAndCancellation(t *testing.T) {
	s, now, o := fixture(t)
	i := detect(t, s, now, o)
	p := core.DefaultPolicy()
	p.DryRun = false
	if e := s.SetPolicy(ctx, operator, p); e != nil {
		t.Fatal(e)
	}
	if e := s.Approve(ctx, operator, i.ID); e != nil {
		t.Fatal(e)
	}
	c, e := s.Claim(ctx, o.Key())
	if e != nil || c == nil {
		t.Fatal(c, e)
	}
	*now = now.Add(121 * time.Second)
	if c, e = s.Claim(ctx, o.Key()); e != nil || c != nil {
		t.Fatal(c, e)
	}
	st, _ := s.Store.View(ctx)
	if st.Incidents[i.ID].State != "Failed" {
		t.Fatal("deadline ignored")
	}
	s, now, o = fixture(t)
	i = detect(t, s, now, o)
	if e = s.Cancel(ctx, operator, i.ID); e != nil {
		t.Fatal(e)
	}
	if c, e = s.Claim(ctx, o.Key()); e != nil || c != nil {
		t.Fatal("cancel claimed")
	}
}
func TestNoIncidentAcrossTelemetryGap(t *testing.T) {
	s, now, o := fixture(t)
	_ = s.Observe(ctx, o)
	*now = now.Add(time.Minute)
	_ = s.Observe(ctx, o)
	st, _ := s.Store.View(ctx)
	if len(st.Incidents) != 0 {
		t.Fatal("stale duration counted as evidence")
	}
}
func TestPolicyValidation(t *testing.T) {
	p := core.DefaultPolicy()
	if p.Validate() != nil {
		t.Fatal("default invalid")
	}
	p.Namespaces = []string{"kube-system"}
	if p.Validate() == nil {
		t.Fatal("protected namespace accepted")
	}
}

func TestApproveAndCancel_BlankIDRejection(t *testing.T) {
	s, _, _ := fixture(t)

	if err := s.Approve(ctx, operator, "   "); !errors.Is(err, core.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for whitespace approve ID, got %v", err)
	}
	if err := s.Cancel(ctx, operator, ""); !errors.Is(err, core.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for empty cancel ID, got %v", err)
	}
}
