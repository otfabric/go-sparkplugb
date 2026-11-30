// SPDX-License-Identifier: MIT

package mqtt5

import (
	"strings"
	"testing"

	"github.com/eclipse/paho.golang/paho"

	"github.com/otfabric/go-sparkplugb/topic"
)

func TestTrustString(t *testing.T) {
	want := map[Trust]string{
		TrustNone: "none", TrustClaimed: "claimed", TrustUnverifiedClaim: "unverified-claim",
		TrustBrokerAttested: "broker-attested", TrustVerified: "verified", Trust(9): "Trust(9)",
	}
	for tr, s := range want {
		if tr.String() != s {
			t.Errorf("%d: %q, want %q", uint8(tr), tr.String(), s)
		}
	}
	src := map[ClaimSource]string{SourceTopic: "topic", SourceUserProperty: "user-property", ClaimSource(0): "ClaimSource(0)"}
	for s, w := range src {
		if s.String() != w {
			t.Errorf("%q, want %q", s.String(), w)
		}
	}
}

func TestClassify(t *testing.T) {
	sp := &topic.Topic{GroupID: "g", Type: topic.NBIRTH, EdgeNodeID: "e"}
	props := []UserProperty{{"u", "1"}, {"a", "x"}, {"b", "y"}, {"b", "z"}}
	got := classify(sp, props, &BrokerContract{AttestedKeys: []string{"a", "b"}})
	want := []Claim{
		{SourceTopic, ClaimGroupID, "g", TrustClaimed},
		{SourceTopic, ClaimEdgeNodeID, "e", TrustClaimed},
		{SourceUserProperty, "u", "1", TrustUnverifiedClaim},
		{SourceUserProperty, "a", "x", TrustBrokerAttested},
		{SourceUserProperty, "b", "y", TrustUnverifiedClaim},
		{SourceUserProperty, "b", "z", TrustUnverifiedClaim},
	}
	if len(got) != len(want) {
		t.Fatalf("claims %v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("claim %d: %v, want %v", i, got[i], want[i])
		}
	}
	if c := classify(nil, props, &BrokerContract{}); c[1].Trust != TrustUnverifiedClaim {
		t.Errorf("an empty contract attests: %v", c)
	}
}

func TestSupports(t *testing.T) {
	m := Metadata{Claims: []Claim{{Source: SourceTopic, Trust: TrustClaimed}}}
	for _, tr := range []Trust{TrustNone, TrustClaimed, TrustUnverifiedClaim} {
		if !m.supports(tr) {
			t.Errorf("%s not supported", tr)
		}
	}
	for _, tr := range []Trust{TrustBrokerAttested, TrustVerified, Trust(7)} {
		if m.supports(tr) {
			t.Errorf("%s supported without evidence", tr)
		}
	}
	m.Claims = append(m.Claims, Claim{Source: SourceUserProperty, Trust: TrustBrokerAttested})
	if !m.supports(TrustBrokerAttested) || m.supports(TrustVerified) {
		t.Error("attested")
	}
}

// FuzzMetadata builds the Metadata of a received PUBLISH from a topic and
// User Properties a peer chose: one claim per property, the topic's claims
// only for a Sparkplug topic, never TrustVerified, and an attested claim
// only for a key of the contract that occurs once.
func FuzzMetadata(f *testing.F) {
	f.Add("spBv1.0/g/DDATA/e/d", "x-broker-user\x00edge-1\x00site\x00A")
	f.Add("spBv1.0/STATE/h", "x-broker-user\x00a\x00x-broker-user\x00b")
	f.Add("not/sparkplug", "")
	f.Fuzz(func(t *testing.T, name, props string) {
		var user paho.UserProperties
		parts := strings.Split(props, "\x00")
		for i := 0; i+1 < len(parts); i += 2 {
			user = append(user, paho.UserProperty{Key: parts[i], Value: parts[i+1]})
		}
		tr := &Transport{BrokerContract: &BrokerContract{AttestedKeys: []string{"x-broker-user"}}}
		m := tr.metadata(&paho.Publish{Topic: name, Properties: &paho.PublishProperties{User: user}})
		topicClaims := 0
		for _, c := range m.Claims {
			switch {
			case c.Trust == TrustVerified || c.Trust == TrustNone:
				t.Fatalf("claim %v", c)
			case c.Source == SourceTopic:
				if c.Trust != TrustClaimed || m.Sparkplug == nil {
					t.Fatalf("topic claim %v of %q", c, name)
				}
				topicClaims++
			case c.Trust == TrustBrokerAttested:
				n := 0
				for _, u := range user {
					if u.Key == c.Key {
						n++
					}
				}
				if c.Key != "x-broker-user" || n != 1 {
					t.Fatalf("attested %v with %d occurrences", c, n)
				}
			}
		}
		if len(m.Claims) != topicClaims+len(user) || len(m.UserProperties) != len(user) {
			t.Fatalf("%d claims, %d topic claims, %d properties", len(m.Claims), topicClaims, len(user))
		}
	})
}
