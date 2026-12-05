// SPDX-License-Identifier: MIT

package edge

import (
	"context"
	"errors"
	"fmt"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/callback"
	"github.com/otfabric/go-sparkplugb/internal/deliver"
)

// Why a walk to another server stopped reconnecting (WalkErr, since
// v0.15.0). ErrRetryDeclined: the RetryPolicy, or the default policy when
// none is configured, answered not to retry. The others match
// ErrRetryPolicyFailed: a configured RetryPolicy gave no answer, and the
// walk stops, since a policy evaluation that failed never authorizes a
// reconnection. ErrRetryPolicyTimeout: it did not return within the
// DecisionTimeout. ErrRetryPolicyPanicked: it panicked.
// ErrRetryPolicyExited (also sparkplugb.ErrCallbackExited): it called
// runtime.Goexit. ErrRetryPolicyNotAsked: it was not called, while
// sparkplugb.MaxAbandonedDecisions earlier calls that did not return within
// the DecisionTimeout still ran.
var (
	ErrRetryDeclined       = errors.New("sparkplugb: walk: the retry policy declined to retry")
	ErrRetryPolicyFailed   = errors.New("sparkplugb: walk: RetryPolicy.ShouldRetry gave no answer")
	ErrRetryPolicyTimeout  = fmt.Errorf("%w: no answer within the DecisionTimeout", ErrRetryPolicyFailed)
	ErrRetryPolicyPanicked = fmt.Errorf("%w: it panicked", ErrRetryPolicyFailed)
	ErrRetryPolicyExited   = fmt.Errorf("%w: %w", ErrRetryPolicyFailed, sparkplugb.ErrCallbackExited)
	ErrRetryPolicyNotAsked = fmt.Errorf("%w: not asked while earlier calls still run", ErrRetryPolicyFailed)
)

// errWalkEnded is what shouldRetry returns when the walk's context ended
// while the policy was asked (Close, Disconnect, the program's Connect):
// the walk stops for no reason of its own, and WalkErr records none.
var errWalkEnded = errors.New("sparkplugb: walk: ended")

// shouldRetry decides whether, and after how long, the walk connects again
// once attempt failed with err. It returns stop, why the walk stops
// reconnecting, nil when it goes on (with wait), errWalkEnded when ctx
// ended meanwhile.
//
// Without a configured RetryPolicy the default policy,
// sparkplugb.ExponentialBackoff{}, decides, on the walk's goroutine: it is
// the library's code and returns at once. A configured one is a decision
// (since v0.14.0): it runs on a goroutine of its own and is waited for
// within the DecisionTimeout, and only its own answer lets the walk go on
// (since v0.15.0). One that does not answer in time is abandoned: it goes
// on unwaited for, counted while it runs (RetryDecisionsRunning, which
// holds one of sparkplugb.MaxAbandonedDecisions until it returns) and in
// all (RetryDecisionsAbandoned), and its answer, when it comes, is ignored
// (RetryDecisionsLate). One that panics or calls runtime.Goexit is counted
// (RetryDecisionsFailed); one not called while MaxAbandonedDecisions
// earlier ones run is counted (RetryDecisionsNotAsked). Each of those stops the walk; none lets
// the default policy decide.
func (n *Node) shouldRetry(ctx context.Context, attempt int, err error) (retry bool, wait time.Duration, stop error) {
	if n.cfg.RetryPolicy == nil {
		if retry, wait = (sparkplugb.ExponentialBackoff{}).ShouldRetry(attempt, err); !retry {
			return false, 0, ErrRetryDeclined
		}
		return true, wait, nil
	}
	var fail *callback.Failure
	derr := n.retryDecider.Decide(ctx, n.decisionTimeout, func(context.Context) {
		fail = callback.Try("RetryPolicy.ShouldRetry", func() { retry, wait = n.cfg.RetryPolicy.ShouldRetry(attempt, err) })
	})
	switch {
	case derr == nil: // the policy returned: what it set is ours to read
		if fail != nil {
			n.retryFailed.Add(1)
			callback.Report(n.cfg.Logger, fail)
			return false, 0, ErrRetryPolicyPanicked
		}
		if !retry {
			return false, 0, ErrRetryDeclined
		}
		return true, wait, nil
	case errors.Is(derr, deliver.ErrExited):
		n.retryFailed.Add(1)
		n.cfg.Logger.Errorf("callback did not return normally: callback=RetryPolicy.ShouldRetry: %v", sparkplugb.ErrCallbackExited)
		return false, 0, ErrRetryPolicyExited
	case ctx.Err() != nil: // the walk ended meanwhile
		return false, 0, errWalkEnded
	case errors.Is(derr, deliver.ErrBusy):
		n.cfg.Logger.Warnf("RetryPolicy.ShouldRetry not asked: %d earlier calls still run: the walk stops", sparkplugb.MaxAbandonedDecisions)
		return false, 0, ErrRetryPolicyNotAsked
	}
	// Abandoned at the DecisionTimeout: retry and wait are not read, the
	// policy may still set them, and its answer is ignored.
	n.cfg.Logger.Warnf("RetryPolicy.ShouldRetry did not answer within %v: the walk stops", n.decisionTimeout)
	return false, 0, ErrRetryPolicyTimeout
}

// WalkErr returns why the last walk to another server stopped reconnecting
// (since v0.15.0): an error that matches ErrRetryDeclined or
// ErrRetryPolicyFailed (and which of its kinds), and the error of the last
// attempt to connect. It returns nil while a walk runs, when none ran, and
// when the last one connected or was ended by Close, Disconnect or the
// program's own Connect.
func (n *Node) WalkErr() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.walkErr
}
