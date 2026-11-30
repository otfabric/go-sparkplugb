// SPDX-License-Identifier: MIT

package mqtt_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/otfabric/go-sparkplugb/mqtt"
)

// TestConnectOptsFormatRedactsPassword: printed ConnectOpts show no
// password, for every verb.
func TestConnectOptsFormatRedactsPassword(t *testing.T) {
	o := mqtt.ConnectOpts{BrokerURL: "ssl://b:8883", Username: "u", Password: "s3cret"}
	for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
		got := fmt.Sprintf(verb, o)
		if strings.Contains(got, "s3cret") || !strings.Contains(got, "[redacted]") || !strings.Contains(got, "ssl://b:8883") {
			t.Errorf("%s: %s", verb, got)
		}
	}
	o.Password = ""
	if got := fmt.Sprintf("%+v", o); strings.Contains(got, "[redacted]") {
		t.Errorf("without a password: %s", got)
	}
}
