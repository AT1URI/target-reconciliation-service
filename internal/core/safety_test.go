package core_test

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ATLURI0001/target-reconciliation-service/internal/core"
)

func approvedFixture(t *testing.T) (*core.Service, *time.Time, core.Observation, core.Incident) {
	t.Helper()
	service, now, observation := fixture(t)
	incident := detect(t, service, now, observation)
	policy := core.DefaultPolicy()
	policy.DetectionSeconds = 5
	policy.DryRun = false
	if err := service.SetPolicy(ctx, operator, policy); err != nil {
		t.Fatal(err)
	}
	if err := service.Approve(ctx, operator, incident.ID); err != nil {
		t.Fatal(err)
	}
	return service, now, observation, incident
}
func TestRecoveredTargetDoesNotClaimApprovedIntervention(t *testing.T) {
	service, _, observation, incident := approvedFixture(t)
	observation.Available = observation.Desired
	observation.Updated = observation.Desired
	if err := service.Observe(ctx, observation); err != nil {
		t.Fatal(err)
	}
	claim, err := service.Claim(ctx, observation.Key())
	if err != nil {
		t.Fatal(err)
	}
	if claim != nil {
		t.Fatalf("healthy workload admitted for mutation: %+v", claim)
	}
	state, err := service.Store.View(ctx)
	if err != nil {
		t.Fatal(err)
	}
	terminal := state.Incidents[incident.ID]
	if terminal.State != "Superseded" || terminal.ExecutionKey != "" || !strings.Contains(terminal.Error, "recovered") {
		t.Fatalf("intervention was not fenced: %+v", terminal)
	}
	if state.Observations[observation.Key()].Image != observation.Image {
		t.Fatal("fence changed target image")
	}
	for _, entry := range state.Audit {
		if entry.Resource == incident.ID && entry.Action == "incident.execute" {
			t.Fatal("recovered target received an execution record")
		}
	}
}
func TestLateHealthyEvidenceCannotBypassDeadline(t *testing.T) {
	service, now, observation, incident := approvedFixture(t)
	claim, err := service.Claim(ctx, observation.Key())
	if err != nil || claim == nil {
		t.Fatalf("claim: %v %v", claim, err)
	}
	if err = service.MarkVerifying(ctx, incident.ID); err != nil {
		t.Fatal(err)
	}
	*now = claim.Deadline
	observation.Image = incident.Plan.Image
	observation.ExecutionKey = claim.ExecutionKey
	observation.Generation++
	observation.ObservedGeneration = observation.Generation
	observation.Available = observation.Desired
	observation.Updated = observation.Desired
	if err = service.Observe(ctx, observation); err != nil {
		t.Fatal(err)
	}
	state, err := service.Store.View(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if state.Incidents[incident.ID].State != "Failed" {
		t.Fatalf("late evidence accepted: %+v", state.Incidents[incident.ID])
	}
	for _, entry := range state.Audit {
		if entry.Resource == incident.ID && entry.Action == "incident.verify" {
			t.Fatal("late verification was recorded as successful")
		}
	}
}
func TestVerificationBindsApprovedContainerAndReplicaCount(t *testing.T) {
	for _, kind := range []string{"container", "replicas"} {
		t.Run(kind, func(t *testing.T) {
			service, _, observation, incident := approvedFixture(t)
			claim, err := service.Claim(ctx, observation.Key())
			if err != nil || claim == nil {
				t.Fatalf("claim: %v %v", claim, err)
			}
			if err = service.MarkVerifying(ctx, incident.ID); err != nil {
				t.Fatal(err)
			}
			observation.Image = incident.Plan.Image
			observation.ExecutionKey = claim.ExecutionKey
			observation.Generation++
			observation.ObservedGeneration = observation.Generation
			observation.Available = observation.Desired
			observation.Updated = observation.Desired
			if kind == "container" {
				observation.Container = "other"
			} else {
				observation.Desired = 1
				observation.Available = 1
				observation.Updated = 1
			}
			if err = service.Observe(ctx, observation); err != nil {
				t.Fatal(err)
			}
			state, err := service.Store.View(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if state.Incidents[incident.ID].State != "Verifying" {
				t.Fatalf("changed verification scope accepted: %+v", state.Incidents[incident.ID])
			}
		})
	}
}
func TestInvalidPolicyViewerDeniedAndAuditedBeforeValidation(t *testing.T) {
	service, _, _ := fixture(t)
	before, err := service.Store.View(ctx)
	if err != nil {
		t.Fatal(err)
	}
	viewer := core.Identity{Subject: "invalid-policy-reader", Role: "viewer"}
	if err = service.SetPolicy(ctx, viewer, core.Policy{}); !errors.Is(err, core.ErrDenied) {
		t.Fatalf("expected authorization denial, got %v", err)
	}
	after, err := service.Store.View(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(after.Audit) != len(before.Audit)+1 {
		t.Fatal("invalid unauthorized request missing audit")
	}
	entry := after.Audit[len(after.Audit)-1]
	if entry.Actor != viewer.Subject || entry.Action != "policy.update" || entry.Result != "denied" {
		t.Fatalf("unexpected denial record: %+v", entry)
	}
	if after.Policy.DetectionSeconds != before.Policy.DetectionSeconds || after.Policy.DryRun != before.Policy.DryRun {
		t.Fatal("unauthorized request changed policy")
	}
}
func TestDetectionWindowBoundsPreventDurationOverflow(t *testing.T) {
	for _, seconds := range []int{0, 86401, int(^uint(0) >> 1)} {
		policy := core.DefaultPolicy()
		policy.DetectionSeconds = seconds
		if err := policy.Validate(); !errors.Is(err, core.ErrInvalid) {
			t.Fatalf("invalid detection window %d accepted: %v", seconds, err)
		}
	}
	policy := core.DefaultPolicy()
	policy.DetectionSeconds = 86400
	if err := policy.Validate(); err != nil {
		t.Fatalf("maximum detection window rejected: %v", err)
	}
}
func TestConcurrentClaimsReplayOnePerTargetExecution(t *testing.T) {
	service, _, observation, incident := approvedFixture(t)
	// Seed another approved proposal for the same target to exercise admission's
	// conflict guard. It represents overlapping incident creation after a new
	// unhealthy interval; only one operation may become active on this target.
	if err := service.Store.Update(ctx, func(state *core.State) error {
		policy := state.Policy
		policy.MaxConcurrent = 10
		state.Policy = policy
		second := state.Incidents[incident.ID]
		second.ID = "competing-incident"
		state.Incidents[second.ID] = second
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	keys := make(chan string, 24)
	for i := 0; i < 24; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			claim, err := service.Claim(ctx, observation.Key())
			if err != nil {
				t.Error(err)
				return
			}
			if claim != nil {
				keys <- claim.ExecutionKey
			}
		}()
	}
	wg.Wait()
	close(keys)
	key := ""
	for got := range keys {
		if key == "" {
			key = got
		}
		if got != key {
			t.Fatalf("competing execution keys admitted: %s and %s", key, got)
		}
	}
	if key == "" {
		t.Fatal("no operation admitted")
	}
	state, err := service.Store.View(ctx)
	if err != nil {
		t.Fatal(err)
	}
	active := 0
	executions := 0
	for _, item := range state.Incidents {
		if item.Target == observation.Key() && item.State == "Executing" {
			active++
		}
	}
	for _, entry := range state.Audit {
		if entry.Action == "incident.execute" {
			executions++
		}
	}
	if active != 1 || executions != 1 {
		t.Fatalf("per-target admission failed: active=%d execution records=%d", active, executions)
	}
	if err = service.MarkVerifying(ctx, key); err != nil {
		t.Fatal(err)
	}
	if claim, err := service.Claim(ctx, observation.Key()); err != nil || claim != nil {
		t.Fatalf("competing proposal admitted during verification: %+v %v", claim, err)
	}
}

func TestConcurrentRecoveryAndApprovalCannotLeaveExecutableProposal(t *testing.T) {
	service, now, observation := fixture(t)
	incident := detect(t, service, now, observation)
	policy := core.DefaultPolicy()
	policy.DryRun = false
	policy.DetectionSeconds = 5
	if err := service.SetPolicy(ctx, operator, policy); err != nil {
		t.Fatal(err)
	}
	observation.Available = observation.Desired
	observation.Updated = observation.Desired
	start := make(chan struct{})
	results := make(chan error, 2)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		results <- service.Approve(ctx, operator, incident.ID)
	}()
	go func() {
		defer wg.Done()
		<-start
		if err := service.Observe(ctx, observation); err != nil {
			results <- err
		}
	}()
	close(start)
	wg.Wait()
	close(results)
	for err := range results {
		if err != nil && !errors.Is(err, core.ErrConflict) {
			t.Fatalf("unexpected concurrent operation error: %v", err)
		}
	}

	state, err := service.Store.View(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := state.Incidents[incident.ID].State; got != "Superseded" {
		t.Fatalf("final incident state = %q, want Superseded", got)
	}
	claim, err := service.Claim(ctx, observation.Key())
	if err != nil || claim != nil {
		t.Fatalf("concurrent recovery left proposal executable: %+v, %v", claim, err)
	}
	supersedeEvents := 0
	executionEvents := 0
	for _, entry := range state.Audit {
		if entry.Resource == incident.ID && entry.Action == "incident.supersede" {
			supersedeEvents++
		}
		if entry.Resource == incident.ID && entry.Action == "incident.execute" {
			executionEvents++
		}
	}
	if supersedeEvents != 1 || executionEvents != 0 {
		t.Fatalf("audit supersede=%d execute=%d", supersedeEvents, executionEvents)
	}
}

func TestConcurrentIncidentCreationDoesNotExceedRetentionCap(t *testing.T) {
	service, now, observation := fixture(t)
	if err := service.Store.Update(ctx, func(state *core.State) error {
		for n := 0; n < 9999; n++ {
			id := fmt.Sprintf("superseded-%05d", n)
			state.Incidents[id] = core.Incident{ID: id, Target: "old-target", State: "Superseded", Created: now.Add(-time.Hour)}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	const workers = 4
	observations := make([]core.Observation, workers)
	for n := range observations {
		observations[n] = observation
		observations[n].Name = fmt.Sprintf("concurrent-%d", n)
		if err := service.Observe(ctx, observations[n]); err != nil {
			t.Fatal(err)
		}
	}
	*now = now.Add(6 * time.Second)
	start := make(chan struct{})
	errorsFound := make(chan error, workers)
	var wg sync.WaitGroup
	for _, item := range observations {
		wg.Add(1)
		go func(item core.Observation) {
			defer wg.Done()
			<-start
			errorsFound <- service.Observe(ctx, item)
		}(item)
	}
	close(start)
	wg.Wait()
	close(errorsFound)
	for err := range errorsFound {
		if err != nil {
			t.Fatal(err)
		}
	}

	state, err := service.Store.View(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := len(state.Incidents); got != 10000 {
		t.Fatalf("incident count = %d, want cap 10000", got)
	}
	for _, item := range observations {
		found := false
		for _, incident := range state.Incidents {
			if incident.Target == item.Key() && incident.State == "AwaitingApproval" {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("concurrent incident for %s was not persisted", item.Key())
		}
	}
}
