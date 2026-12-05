// SPDX-License-Identifier: MIT

package edge

import (
	"context"
	"errors"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/callback"
	"github.com/otfabric/go-sparkplugb/internal/deliver"
)

// shouldRetry asks the RetryPolicy whether, and after how long, the walk
// connects again once attempt failed with err, and reports whether the walk
// goes on. The policy is a decision (since v0.14.0): it runs on a goroutine
// of its own and is waited for within the DecisionTimeout. One that does not
// answer in time goes on unwaited for, counted
// (DeliveryStats.RetryDecisionsAbandoned, RetryDecisionsRunning), and the
// default policy, sparkplugb.ExponentialBackoff{}, decides instead; so it
// does while MaxAbandonedDecisions of them run, without asking the policy
// (RetryDecisionsNotAsked). A policy that does not return normally (a
// panic, runtime.Goexit) ends the walk, and so does the end of ctx (Close,
// Disconnect).
func (n *Node) shouldRetry(ctx context.Context, attempt int, err error) (bool, time.Duration) {
	var retry bool
	var wait time.Duration
	var fail *callback.Failure
	derr := n.retryDecider.Decide(ctx, n.decisionTimeout, func(context.Context) {
		fail = callback.Try("RetryPolicy.ShouldRetry", func() { retry, wait = n.cfg.RetryPolicy.ShouldRetry(attempt, err) })
	})
	switch {
	case derr == nil: // the policy returned: what it set is ours to read
		if fail != nil {
			callback.Report(n.cfg.Logger, fail)
			return false, 0
		}
		return retry, wait
	case errors.Is(derr, deliver.ErrExited):
		n.cfg.Logger.Errorf("callback did not return normally: callback=RetryPolicy.ShouldRetry: %v", sparkplugb.ErrCallbackExited)
		return false, 0
	case ctx.Err() != nil: // the walk ended meanwhile
		return false, 0
	}
	// Abandoned at the DecisionTimeout, or not asked: retry and wait are not
	// read, the policy may still set them.
	n.cfg.Logger.Warnf("RetryPolicy.ShouldRetry did not answer within %v (%v): the default policy decides", n.decisionTimeout, derr)
	return sparkplugb.ExponentialBackoff{}.ShouldRetry(attempt, err)
}
