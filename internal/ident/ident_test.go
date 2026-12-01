// SPDX-License-Identifier: MIT

package ident

import (
	"context"
	"errors"
	"testing"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/callback"
	"github.com/otfabric/go-sparkplugb/internal/fake"
	"github.com/otfabric/go-sparkplugb/mqtt"
)

var who = sparkplugb.PublisherIdentity{Result: sparkplugb.IdentityResolved, Identity: sparkplugb.Identity{Name: "a", Trust: sparkplugb.TrustClaimed}}

type plain struct{ mqtt.Transport }

func TestSubscribe(t *testing.T) {
	for name, wrap := range map[string]func(*fake.Transport) mqtt.Transport{
		"capable": func(tr *fake.Transport) mqtt.Transport { return tr },
		"plain":   func(tr *fake.Transport) mqtt.Transport { return plain{tr} },
	} {
		t.Run(name, func(t *testing.T) {
			tr := &fake.Transport{Resolve: func(string) sparkplugb.PublisherIdentity { return who }}
			ctx := context.Background()
			if err := tr.Connect(ctx, mqtt.ConnectOpts{}); err != nil {
				t.Fatal(err)
			}
			var got sparkplugb.PublisherIdentity
			if err := Subscribe(ctx, wrap(tr), "a/#", 1, func(_ string, _ []byte, r mqtt.ResolveFunc) {
				got = Resolve(sparkplugb.NopLogger(), r)
			}); err != nil {
				t.Fatal(err)
			}
			tr.Deliver(1, "a/b", nil)
			want := who
			if name == "plain" {
				want = sparkplugb.PublisherIdentity{}
			}
			if got != want {
				t.Errorf("identity %+v, want %+v", got, want)
			}
		})
	}
}

func TestResolvePanics(t *testing.T) {
	got := Resolve(sparkplugb.NopLogger(), func() sparkplugb.PublisherIdentity { panic("boom") })
	var fail *callback.Failure
	if got.Result != sparkplugb.IdentityFailed || !errors.As(got.Err, &fail) || fail.Callback != "mqtt.ResolveFunc" {
		t.Errorf("identity %+v, want failed by the resolver's panic", got)
	}
}
