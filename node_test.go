// SPDX-License-Identifier: MIT

package sparkplugb

import "testing"

func TestNodeEventKindString(t *testing.T) {
	for k, want := range map[NodeEventKind]string{
		EventNodeAllowed:         "node_allowed",
		EventSeqGap:              "seq_gap",
		EventRebirthNotRequested: "rebirth_not_requested",
		0:                        "unknown",
		99:                       "unknown",
	} {
		if got := k.String(); got != want {
			t.Errorf("%d: %q, want %q", k, got, want)
		}
	}
	for r, want := range map[RebirthReason]string{
		RebirthSeqGap:       "seq_gap",
		RebirthMissed:       "missed",
		RebirthDecisionBusy: "decision_busy",
		0:                   "unknown",
		42:                  "unknown",
	} {
		if got := r.String(); got != want {
			t.Errorf("%d: %q, want %q", r, got, want)
		}
	}
}
