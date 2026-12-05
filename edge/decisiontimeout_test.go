// SPDX-License-Identifier: MIT

package edge

import (
	"errors"
	"testing"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/fake"
)

// TestDecisionTimeoutBound: New takes a DecisionTimeout up to
// sparkplugb.MaxDecisionTimeout, zero and negative values (the default)
// included, and rejects a larger one with sparkplugb.ErrInvalidConfig.
func TestDecisionTimeoutBound(t *testing.T) {
	for _, d := range []time.Duration{-time.Second, 0, time.Millisecond, sparkplugb.MaxDecisionTimeout} {
		cfg := testConfig()
		cfg.DecisionTimeout = d
		r, err := New(&fake.Transport{}, cfg)
		if err != nil {
			t.Errorf("DecisionTimeout %v: %v", d, err)
			continue
		}
		_ = r.Close(t.Context())
	}
	for _, d := range []time.Duration{sparkplugb.MaxDecisionTimeout + 1, 24 * time.Hour} {
		cfg := testConfig()
		cfg.DecisionTimeout = d
		if _, err := New(&fake.Transport{}, cfg); !errors.Is(err, sparkplugb.ErrInvalidConfig) {
			t.Errorf("DecisionTimeout %v: %v, want ErrInvalidConfig", d, err)
		}
	}
}
