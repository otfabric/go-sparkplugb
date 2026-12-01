// SPDX-License-Identifier: MIT

package sparkplugb

import (
	"errors"
	"strings"
	"testing"
)

func TestTrustString(t *testing.T) {
	for v, want := range map[Trust]string{
		TrustNone: "none", TrustClaimed: "claimed", TrustUnverifiedClaim: "unverified-claim",
		TrustBrokerAttested: "broker-attested", TrustVerified: "verified", Trust(9): "Trust(9)",
	} {
		if got := v.String(); got != want {
			t.Errorf("Trust(%d) = %q, want %q", uint8(v), got, want)
		}
	}
}

func TestClaimSourceString(t *testing.T) {
	for v, want := range map[ClaimSource]string{
		SourceTopic: "topic", SourceUserProperty: "user-property", ClaimSource(0): "ClaimSource(0)",
	} {
		if got := v.String(); got != want {
			t.Errorf("ClaimSource(%d) = %q, want %q", uint8(v), got, want)
		}
	}
}

func TestIdentityResultString(t *testing.T) {
	for v, want := range map[IdentityResult]string{
		IdentityUnresolved: "unresolved", IdentityResolved: "resolved", IdentityFailed: "failed",
		IdentityResult(7): "IdentityResult(7)",
	} {
		if got := v.String(); got != want {
			t.Errorf("IdentityResult(%d) = %q, want %q", uint8(v), got, want)
		}
	}
}

// Require accepts only a resolved identity with an accepted Trust; an
// unresolved one never passes, nor does TrustNone.
func TestPublisherIdentityRequire(t *testing.T) {
	resolved := func(tr Trust) PublisherIdentity {
		return PublisherIdentity{Result: IdentityResolved, Identity: Identity{Name: "x", Trust: tr}}
	}
	cause := errors.New("lookup failed")
	for _, c := range []struct {
		name   string
		id     PublisherIdentity
		accept []Trust
		ok     bool
		msg    string
	}{
		{"attested accepted", resolved(TrustBrokerAttested), []Trust{TrustBrokerAttested, TrustVerified}, true, ""},
		{"claimed refused", resolved(TrustClaimed), []Trust{TrustBrokerAttested}, false, "trust claimed not accepted"},
		{"none never accepted", resolved(TrustNone), []Trust{TrustNone}, false, "trust none not accepted"},
		{"nothing accepted", resolved(TrustVerified), nil, false, "trust verified not accepted"},
		{"unresolved", PublisherIdentity{}, []Trust{TrustClaimed}, false, "unresolved"},
		{"failed", PublisherIdentity{Result: IdentityFailed, Err: cause}, []Trust{TrustClaimed}, false, "resolution failed: lookup failed"},
		{"failed without cause", PublisherIdentity{Result: IdentityFailed}, []Trust{TrustClaimed}, false, "resolution failed"},
		{"unknown result", PublisherIdentity{Result: IdentityResult(9), Identity: Identity{Trust: TrustClaimed}}, []Trust{TrustClaimed}, false, "IdentityResult(9)"},
	} {
		err := c.id.Require(c.accept...)
		if c.ok {
			if err != nil {
				t.Errorf("%s: %v", c.name, err)
			}
			continue
		}
		if !errors.Is(err, ErrIdentityRequired) || !strings.HasSuffix(err.Error(), c.msg) {
			t.Errorf("%s: %v, want ErrIdentityRequired ending in %q", c.name, err, c.msg)
		}
	}
	if err := (PublisherIdentity{Result: IdentityFailed, Err: cause}).Require(TrustClaimed); !errors.Is(err, cause) {
		t.Errorf("failed: %v does not wrap the cause", err)
	}
}

// The decision and report types stay comparable with a PublisherIdentity in
// them (NodeRequest has Metrics, a slice, and never was).
func TestIdentityComparable(t *testing.T) {
	a := NodeEvent{Kind: EventNodeAllowed, Publisher: PublisherIdentity{Result: IdentityResolved}}
	if b := a; a != b {
		t.Error("NodeEvent not equal to its copy")
	}
}
