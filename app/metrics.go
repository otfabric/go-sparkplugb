// SPDX-License-Identifier: MIT

package app

import "time"

// Metrics receives the events of an application, to count and time them:
// set it as Config.Metrics. Each method is called on the application's
// delivery worker, in order (OnSessionDrop and OnHeldDrop, when it implements
// them, on the worker of the facts, beside it: since v0.17.0), or on the goroutine of a call of the application
// (Connect, Disconnect, Close) for what that call does (since v0.11.0):
// they must be safe for concurrent use and quick. Embed NopMetrics to implement only some.
type Metrics interface {
	// OnConnect is called once for each Connect that a closed application does not
	// refuse at once, as it returns, on its caller's goroutine, after the
	// OnState calls it made: with the broker's URL, how long Connect took and
	// the error it returns (since v0.17.0; before, it was never called).
	OnConnect(brokerURL string, d time.Duration, err error)
	OnMessage(messageType string)
	OnStateChange(old, new State)
	OnNodeBirth(groupID, nodeID string)
	OnNodeDeath(groupID, nodeID string)
}

// NopMetrics implements Metrics with methods that do nothing; embed it.
type NopMetrics struct{}

func (NopMetrics) OnConnect(string, time.Duration, error) {}
func (NopMetrics) OnMessage(string)                       {}
func (NopMetrics) OnStateChange(State, State)             {}
func (NopMetrics) OnNodeBirth(string, string)             {}
func (NopMetrics) OnNodeDeath(string, string)             {}
