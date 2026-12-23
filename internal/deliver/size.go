// SPDX-License-Identifier: MIT

package deliver

import sparkplugb "github.com/otfabric/go-sparkplugb"

// factBase is what a fact holds besides its strings, about.
const factBase = 256

// FactSize returns about how many bytes a fact holds that has the strings
// ss, for the byte bound of the facts that wait (sparkplugb.MaxQueuedFactBytes).
func FactSize(ss ...string) int {
	n := factBase
	for _, s := range ss {
		n += len(s)
	}
	return n
}

// EventSize is FactSize of e. The text of an error is counted for the errors
// the library makes from what a publisher sent: Error of an application's
// error (EventNodeRefused) is application code, which is not called here.
func EventSize(e sparkplugb.NodeEvent) int {
	n := FactSize(e.GroupID, e.EdgeNodeID, e.DeviceID, e.Publisher.Identity.Name)
	if e.Err != nil && (e.Kind == sparkplugb.EventMalformed || e.Kind == sparkplugb.EventInvalidTemplate) {
		n += len(e.Err.Error())
	}
	return n
}
