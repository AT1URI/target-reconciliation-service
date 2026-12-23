package tests

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ATLURI0001/target-reconciliation-service/internal/core"
	"github.com/ATLURI0001/target-reconciliation-service/internal/store"
	"github.com/jackc/pgx/v5"
)

// TestPostgresWorkflow exercises the actual durable service and SQL repository.
// Observations are synthetic test input; this test does not exercise Kubernetes.
func TestPostgresWorkflow(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL required; actual PostgreSQL workflow not executed")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	repository, err := store.NewPostgres(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer repository.Close()
	service := core.NewService(repository)
	now := time.Now().UTC()
	service.Now = func() time.Time { return now }
	operator := core.Identity{Subject: "workflow-test-operator", Role: "operator"}
	viewer := core.Identity{Subject: "workflow-test-viewer", Role: "viewer"}
	clusterID := fmt.Sprintf("workflow-%d", time.Now().UnixNano())
	if err = service.Register(ctx, operator, core.Cluster{ID: clusterID, Environment: "test"}); err != nil {
		t.Fatal(err)
	}
	policy := core.DefaultPolicy()
	policy.DetectionSeconds = 1
	policy.DryRun = false
	if err = service.SetPolicy(ctx, operator, policy); err != nil {
		t.Fatal(err)
	}
	recoveryImage := "example.invalid/catalog@sha256:" + strings.Repeat("a", 64)
	observation := core.Observation{Cluster: clusterID, Namespace: "trs-demo", Name: "catalog", UID: "workflow-test-uid", ResourceVersion: "1", Image: "example.invalid/catalog:failed-release", HealthyImage: recoveryImage, Container: "catalog", Generation: 2, ObservedGeneration: 2, Desired: 1, Replicas: 1, Available: 0, Updated: 0, OptIn: true}
	if err = service.Observe(ctx, observation); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Second)
	if err = service.Observe(ctx, observation); err != nil {
		t.Fatal(err)
	}
	state, err := repository.View(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var incident core.Incident
	for _, item := range state.Incidents {
		if item.Target == observation.Key() {
			incident = item
			break
		}
	}
	if incident.ID == "" || incident.State != "AwaitingApproval" {
		t.Fatalf("detection did not propose approval: %+v", incident)
	}
	if err = service.Approve(ctx, viewer, incident.ID); !errors.Is(err, core.ErrDenied) {
		t.Fatalf("viewer approval expected denied, got %v", err)
	}
	state, err = repository.View(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if state.Incidents[incident.ID].State != "AwaitingApproval" {
		t.Fatal("unauthorized approval changed incident state")
	}
	if err = service.Approve(ctx, operator, incident.ID); err != nil {
		t.Fatal(err)
	}
	claimed, err := service.Claim(ctx, observation.Key())
	if err != nil {
		t.Fatal(err)
	}
	if claimed == nil || claimed.ExecutionKey == "" || claimed.State != "Executing" {
		t.Fatalf("execution not claimed: %+v", claimed)
	}
	// A new connection pool and service emulate persisted workflow restart. No
	// process crash or Kubernetes API execution is implied by this boundary.
	reconnected, err := store.NewPostgres(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer reconnected.Close()
	resumed := core.NewService(reconnected)
	resumed.Now = func() time.Time { return now }
	replay, err := resumed.Claim(ctx, observation.Key())
	if err != nil {
		t.Fatal(err)
	}
	if replay == nil || replay.ExecutionKey != claimed.ExecutionKey {
		t.Fatalf("durable operation key changed across service reconstruction: %+v", replay)
	}
	if err = resumed.MarkVerifying(ctx, incident.ID); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Second)
	observation.ResourceVersion = "2"
	observation.Image = recoveryImage
	observation.ExecutionKey = claimed.ExecutionKey
	observation.Generation = 3
	observation.ObservedGeneration = 3
	observation.Available = 1
	observation.Updated = 1
	if err = resumed.Observe(ctx, observation); err != nil {
		t.Fatal(err)
	}
	final, err := repository.View(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if final.Incidents[incident.ID].State != "Resolved" {
		t.Fatalf("post-action verification: %+v", final.Incidents[incident.ID])
	}
	expected := map[string]bool{"incident.detect": false, "plan.evaluate": false, "incident.approve": false, "incident.execute": false, "incident.transition": false, "incident.verify": false}
	denialFound := false
	for _, entry := range final.Audit {
		if entry.Resource != incident.ID {
			continue
		}
		if _, ok := expected[entry.Action]; ok {
			expected[entry.Action] = true
		}
		if entry.Actor == viewer.Subject && entry.Action == "incident.approve" && entry.Result == "denied" {
			denialFound = true
		}
	}
	for action, found := range expected {
		if !found {
			t.Errorf("durable audit missing %s", action)
		}
	}
	if !denialFound {
		t.Fatal("authorization denial was not persistently audited")
	}

	recoveryObservation := observation
	recoveryObservation.Name = "recovery-before-approval"
	recoveryObservation.UID = "workflow-recovery-uid"
	recoveryObservation.ResourceVersion = "1"
	recoveryObservation.Image = "example.invalid/catalog:recovery-failure"
	recoveryObservation.Available = 0
	recoveryObservation.Updated = 0
	if err = resumed.Observe(ctx, recoveryObservation); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Second)
	if err = resumed.Observe(ctx, recoveryObservation); err != nil {
		t.Fatal(err)
	}
	recoveryObservation.Available = recoveryObservation.Desired
	recoveryObservation.Updated = recoveryObservation.Desired
	now = now.Add(time.Second)
	if err = resumed.Observe(ctx, recoveryObservation); err != nil {
		t.Fatal(err)
	}
	persisted, err := repository.View(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var superseded core.Incident
	for _, item := range persisted.Incidents {
		if item.Target == recoveryObservation.Key() {
			superseded = item
			break
		}
	}
	if superseded.ID == "" || superseded.State != "Superseded" {
		t.Fatalf("recovery transition was not persisted: %+v", superseded)
	}
	audited := false
	for _, entry := range persisted.Audit {
		if entry.Resource == superseded.ID && entry.Action == "incident.supersede" {
			audited = true
			break
		}
	}
	if !audited {
		t.Fatal("recovery transition was not persistently audited")
	}
	t.Logf("actual PostgreSQL workflow resolved incident; stable execution key across reconstructed service; denied viewer approval audited")
}

func TestPostgresRetentionTransactions(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL required; PostgreSQL retention transactions not executed")
	}
	t.Run("concurrent creation respects cap", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		repository, _ := newIsolatedPostgres(t, ctx, dsn)
		now := time.Now().UTC()
		clusterID := fmt.Sprintf("cap-%d", now.UnixNano())
		if err := seedRetentionState(ctx, repository, now, clusterID, 9998, true, "cap-candidate"); err != nil {
			t.Fatal(err)
		}
		service := core.NewService(repository)
		service.Now = func() time.Time { return now }
		const workers = 4
		observations := make([]core.Observation, workers)
		for n := range observations {
			observations[n] = retentionObservation(clusterID, fmt.Sprintf("parallel-%d", n))
			if err := service.Observe(ctx, observations[n]); err != nil {
				t.Fatal(err)
			}
		}
		now = now.Add(2 * time.Second)
		start := make(chan struct{})
		results := make(chan error, workers)
		var wg sync.WaitGroup
		for _, observation := range observations {
			wg.Add(1)
			go func(observation core.Observation) {
				defer wg.Done()
				<-start
				results <- service.Observe(ctx, observation)
			}(observation)
		}
		close(start)
		wg.Wait()
		close(results)
		for err := range results {
			if err != nil {
				t.Fatal(err)
			}
		}
		state, err := repository.View(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(state.Incidents) != 10000 {
			t.Fatalf("incident count = %d, want cap 10000", len(state.Incidents))
		}
		for _, observation := range observations {
			found := false
			for _, incident := range state.Incidents {
				if incident.Target == observation.Key() && incident.State == "AwaitingApproval" {
					found = true
					break
				}
			}
			if !found {
				t.Fatalf("concurrent incident for %s was not persisted", observation.Key())
			}
		}
	})

	for _, failurePoint := range []string{"audit insert", "state update"} {
		t.Run(failurePoint+" failure rolls back prune", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			repository, isolatedDSN := newIsolatedPostgres(t, ctx, dsn)
			now := time.Now().UTC()
			suffix := fmt.Sprintf("%d", now.UnixNano())
			clusterID := "rollback-" + suffix
			candidateID := "prune-candidate-" + suffix
			if err := seedRetentionState(ctx, repository, now, clusterID, 10000, false, candidateID); err != nil {
				t.Fatal(err)
			}

			db, err := pgx.Connect(ctx, isolatedDSN)
			if err != nil {
				t.Fatal(err)
			}
			functionName := "trs_test_fail_" + strings.ReplaceAll(failurePoint, " ", "_") + "_" + suffix
			triggerName := "trs_test_trigger_" + suffix
			table := "rp_audit"
			if failurePoint == "state update" {
				table = "rp_state"
			}
			defer func() {
				if _, err := db.Exec(context.Background(), fmt.Sprintf("DROP TRIGGER IF EXISTS %s ON %s", triggerName, table)); err != nil {
					t.Error(err)
				}
				if _, err := db.Exec(context.Background(), fmt.Sprintf("DROP FUNCTION IF EXISTS %s()", functionName)); err != nil {
					t.Error(err)
				}
				if err := db.Close(context.Background()); err != nil {
					t.Error(err)
				}
			}()
			if failurePoint == "audit insert" {
				sql := fmt.Sprintf(`CREATE FUNCTION %s() RETURNS trigger LANGUAGE plpgsql AS $$
					BEGIN
						IF NEW.action = 'incident.prune' AND NEW.resource = '%s' THEN
							RAISE EXCEPTION 'injected audit insert failure';
						END IF;
						RETURN NEW;
					END;
				$$`, functionName, candidateID)
				if _, err = db.Exec(ctx, sql); err != nil {
					t.Fatal(err)
				}
				if _, err = db.Exec(ctx, fmt.Sprintf("CREATE TRIGGER %s BEFORE INSERT ON rp_audit FOR EACH ROW EXECUTE FUNCTION %s()", triggerName, functionName)); err != nil {
					t.Fatal(err)
				}
			} else {
				sql := fmt.Sprintf(`CREATE FUNCTION %s() RETURNS trigger LANGUAGE plpgsql AS $$
					BEGIN
						IF NOT ((NEW.document->'incidents') ? '%s') THEN
							RAISE EXCEPTION 'injected state update failure';
						END IF;
						RETURN NEW;
					END;
				$$`, functionName, candidateID)
				if _, err = db.Exec(ctx, sql); err != nil {
					t.Fatal(err)
				}
				if _, err = db.Exec(ctx, fmt.Sprintf("CREATE TRIGGER %s BEFORE UPDATE ON rp_state FOR EACH ROW EXECUTE FUNCTION %s()", triggerName, functionName)); err != nil {
					t.Fatal(err)
				}
			}

			service := core.NewService(repository)
			service.Now = func() time.Time { return now }
			observation := retentionObservation(clusterID, "rollback-workload")
			if err := service.Observe(ctx, observation); err != nil {
				t.Fatal(err)
			}
			before, err := repository.View(ctx)
			if err != nil {
				t.Fatal(err)
			}
			now = now.Add(2 * time.Second)
			if err := service.Observe(ctx, observation); err == nil {
				t.Fatal("expected injected persistence failure")
			}
			after, err := repository.View(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if len(after.Incidents) != 10000 || len(after.Audit) != len(before.Audit) {
				t.Fatalf("failed transaction partially persisted: incidents=%d audit=%d", len(after.Incidents), len(after.Audit))
			}
			if _, ok := after.Incidents[candidateID]; !ok {
				t.Fatal("eligible incident was pruned despite transaction failure")
			}
			for _, incident := range after.Incidents {
				if incident.Target == observation.Key() {
					t.Fatalf("new incident persisted despite transaction failure: %+v", incident)
				}
			}
			var auditRows int
			if err := db.QueryRow(ctx, "SELECT count(*) FROM rp_audit").Scan(&auditRows); err != nil {
				t.Fatal(err)
			}
			if auditRows != len(before.Audit) {
				t.Fatalf("audit table row count = %d, want %d", auditRows, len(before.Audit))
			}
		})
	}
}

func newIsolatedPostgres(t *testing.T, ctx context.Context, dsn string) (*store.Postgres, string) {
	t.Helper()
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	schema := fmt.Sprintf("rp_reliability_test_%d", time.Now().UnixNano())
	quotedSchema := pgx.Identifier{schema}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+quotedSchema); err != nil {
		if closeErr := admin.Close(ctx); closeErr != nil {
			t.Error(closeErr)
		}
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(), "DROP SCHEMA "+quotedSchema+" CASCADE"); err != nil {
			t.Error(err)
		}
		if err := admin.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	isolatedDSN := dsn
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil {
			t.Fatal(err)
		}
		query := u.Query()
		query.Set("search_path", schema)
		u.RawQuery = query.Encode()
		isolatedDSN = u.String()
	} else {
		isolatedDSN += " search_path=" + schema
	}
	repository, err := store.NewPostgres(ctx, isolatedDSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(repository.Close)
	return repository, isolatedDSN
}

func seedRetentionState(ctx context.Context, repository core.Store, now time.Time, clusterID string, count int, allSuperseded bool, candidateID string) error {
	return repository.Update(ctx, func(state *core.State) error {
		state.Clusters[clusterID] = core.Cluster{ID: clusterID, Environment: "test"}
		state.Policy = core.DefaultPolicy()
		state.Policy.DetectionSeconds = 1
		state.Policy.DryRun = false
		for n := 0; n < count; n++ {
			id := fmt.Sprintf("seeded-%05d", n)
			incidentState := "AwaitingApproval"
			created := now
			if n == 0 {
				id = candidateID
			}
			if n == 0 || allSuperseded {
				incidentState = "Superseded"
				created = time.Time{}
			}
			state.Incidents[id] = core.Incident{ID: id, Target: "old-target", State: incidentState, Created: created}
		}
		return nil
	})
}

func retentionObservation(clusterID, name string) core.Observation {
	return core.Observation{
		Cluster: clusterID, Namespace: "trs-demo", Name: name, UID: "uid-" + name,
		ResourceVersion: "1", Image: "example.invalid/catalog:broken",
		HealthyImage: "example.invalid/catalog@sha256:" + strings.Repeat("a", 64),
		Container:    "catalog", Generation: 1, ObservedGeneration: 1,
		Desired: 1, Replicas: 1, OptIn: true,
	}
}
