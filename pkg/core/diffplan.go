package core

import "strings"

// ResourceDiff describes discrepancies between desired and actual state.
type ResourceDiff struct {
	ResourceID string `json:"resource_id"`
	Action     string `json:"action"` // "CREATE", "UPDATE", "DELETE", "NOOP"
	Details    string `json:"details"`
}

// DiffPlan aggregates a batch of planned reconciliation actions.
type DiffPlan struct {
	PlanID  string         `json:"plan_id"`
	Diffs   []ResourceDiff `json:"diffs"`
}

func normalizeAction(action string) string {
	return strings.ToUpper(strings.TrimSpace(action))
}

// ActionCounts summarizes normalized non-empty operations required to achieve convergence.
func (p DiffPlan) ActionCounts() map[string]int {
	counts := make(map[string]int)
	for _, d := range p.Diffs {
		if norm := normalizeAction(d.Action); norm != "" {
			counts[norm]++
		}
	}
	return counts
}

// NeedsAction returns true if any non-NOOP operations are pending.
func (p DiffPlan) NeedsAction() bool {
	for _, d := range p.Diffs {
		if norm := normalizeAction(d.Action); norm != "" && norm != "NOOP" {
			return true
		}
	}
	return false
}

// ActionableDiffs returns a slice containing only non-NOOP resource diffs.
func (p DiffPlan) ActionableDiffs() []ResourceDiff {
	var actionable []ResourceDiff
	for _, d := range p.Diffs {
		if norm := normalizeAction(d.Action); norm != "" && norm != "NOOP" {
			actionable = append(actionable, d)
		}
	}
	return actionable
}
