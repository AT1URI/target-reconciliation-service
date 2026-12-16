package core

import "testing"

func TestDiffPlan(t *testing.T) {
	plan := DiffPlan{
		PlanID: "plan-001",
		Diffs: []ResourceDiff{
			{ResourceID: "r1", Action: "CREATE"},
			{ResourceID: "r2", Action: "UPDATE"},
			{ResourceID: "r3", Action: "NOOP"},
			{ResourceID: "r4", Action: "CREATE"},
		},
	}

	counts := plan.ActionCounts()
	if counts["CREATE"] != 2 {
		t.Fatalf("expected 2 CREATE actions, got %d", counts["CREATE"])
	}
	if counts["UPDATE"] != 1 {
		t.Fatalf("expected 1 UPDATE action, got %d", counts["UPDATE"])
	}
	if counts["NOOP"] != 1 {
		t.Fatalf("expected 1 NOOP action, got %d", counts["NOOP"])
	}

	if !plan.NeedsAction() {
		t.Fatal("expected NeedsAction to return true when CREATE/UPDATE diffs exist")
	}

	// All NOOP plan
	noopPlan := DiffPlan{
		PlanID: "plan-002",
		Diffs: []ResourceDiff{
			{ResourceID: "r1", Action: "NOOP"},
			{ResourceID: "r2", Action: "NOOP"},
		},
	}
	if noopPlan.NeedsAction() {
		t.Fatal("expected NeedsAction to return false for all-NOOP plan")
	}
}

func TestDiffPlan_NormalizationAndActionableDiffs(t *testing.T) {
	whitespaceNoop := DiffPlan{
		PlanID: "plan-003",
		Diffs: []ResourceDiff{
			{ResourceID: "r1", Action: " noop "},
			{ResourceID: "r2", Action: ""},
			{ResourceID: "r3", Action: "NOOP"},
		},
	}
	if whitespaceNoop.NeedsAction() {
		t.Fatal("expected NeedsAction false when diffs are normalized NOOP or empty")
	}
	if len(whitespaceNoop.ActionableDiffs()) != 0 {
		t.Fatalf("expected 0 actionable diffs, got %d", len(whitespaceNoop.ActionableDiffs()))
	}
	counts := whitespaceNoop.ActionCounts()
	if counts["NOOP"] != 2 {
		t.Fatalf("expected 2 normalized NOOP entries, got %d", counts["NOOP"])
	}

	mixed := DiffPlan{
		PlanID: "plan-004",
		Diffs: []ResourceDiff{
			{ResourceID: "r1", Action: " create "},
			{ResourceID: "r2", Action: "noop"},
			{ResourceID: "r3", Action: "delete"},
		},
	}
	if !mixed.NeedsAction() {
		t.Fatal("expected NeedsAction true for mixed normalized plan")
	}
	actionable := mixed.ActionableDiffs()
	if len(actionable) != 2 || actionable[0].ResourceID != "r1" || actionable[1].ResourceID != "r3" {
		t.Fatalf("unexpected actionable diffs: %+v", actionable)
	}
}
