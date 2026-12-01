// SPDX-License-Identifier: MIT

package fake

import (
	"testing"

	"github.com/otfabric/go-sparkplugb/mqtt"
)

func TestMatch(t *testing.T) {
	for _, tc := range []struct {
		filter, topic string
		want          bool
	}{
		{"a/b", "a/b", true},
		{"a/b", "a/c", false},
		{"a/+", "a/c", true},
		{"a/+", "a/c/d", false},
		{"a/#", "a/c/d", true},
		{"#", "a", true},
		{"a/b/c", "a/b", false},
	} {
		if got := Match(tc.filter, tc.topic); got != tc.want {
			t.Errorf("Match(%q, %q) = %v", tc.filter, tc.topic, got)
		}
	}
}

func TestDeliverWithoutHandler(t *testing.T) {
	var tr Transport
	if err := tr.Connect(t.Context(), mqttOpts()); err != nil {
		t.Fatal(err)
	}
	if tr.Deliver(1, "a/b", nil) {
		t.Error("a message without a subscription reached a handler")
	}
}

func mqttOpts() mqtt.ConnectOpts { return mqtt.ConnectOpts{} }
