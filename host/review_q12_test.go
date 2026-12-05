// SPDX-License-Identifier: MIT

package host

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-sparkplugb/internal/fake"
)

// q12Logger records what reaches the application's Logger.
type q12Logger struct {
	mu    sync.Mutex
	lines []string
}

func (l *q12Logger) add(format string, args ...any) {
	l.mu.Lock()
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
	l.mu.Unlock()
}
func (l *q12Logger) Debugf(f string, a ...any) { l.add(f, a...) }
func (l *q12Logger) Infof(f string, a ...any)  { l.add(f, a...) }
func (l *q12Logger) Warnf(f string, a ...any)  { l.add(f, a...) }
func (l *q12Logger) Errorf(f string, a ...any) { l.add(f, a...) }
func (l *q12Logger) has(sub string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, s := range l.lines {
		if strings.Contains(s, sub) {
			return true
		}
	}
	return false
}

// q12Field returns the DeliveryStats field name of s, and whether there is
// one: read by name, so that the test builds on releases without it (it
// then fails on what it finds, not on a compile error).
func q12Field(s any, name string) (any, bool) {
	f := reflect.ValueOf(s).FieldByName(name)
	if !f.IsValid() {
		return nil, false
	}
	return f.Interface(), true
}

// q12Account returns CallbacksLeftRunning and CallbacksAbandoned of s, -1
// for a field that is not there.
func q12Account(s any) (leftRunning, abandoned int64) {
	leftRunning, abandoned = -1, -1
	if v, ok := q12Field(s, "CallbacksLeftRunning"); ok {
		leftRunning = int64(v.(int))
	}
	if v, ok := q12Field(s, "CallbacksAbandoned"); ok {
		abandoned = int64(v.(uint64))
	}
	return leftRunning, abandoned
}

// TestReviewQ12_CloseAccountsForTheCallbackItLeft (Q12 F-2): Close returns
// at MaxCloseDrain while OnState blocks on the delivery worker and leaves it
// running. DeliveryStats accounts for it: CallbacksLeftRunning 1 and
// CallbacksAbandoned 1 while it runs, 0 and 1 once it has returned. Before,
// the only account was a warn line queued for the same (blocked) worker,
// which Close then discarded.
func TestReviewQ12_CloseAccountsForTheCallbackItLeft(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		log := &q12Logger{}
		cfg := testConfig()
		cfg.Logger = log
		cfg.OnState = func(_, s State) {
			if s == Disconnected {
				close(entered)
				<-release
			}
		}
		a, err := New(&fake.Transport{}, cfg)
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		if err := a.Connect(ctx); err != nil {
			t.Fatal(err)
		}
		if err := a.Close(ctx); err != nil {
			t.Fatalf("Close: %v", err)
		}
		<-entered
		during := a.DeliveryStats()
		close(release)
		synctest.Wait()
		time.Sleep(time.Second)
		after := a.DeliveryStats()
		dl, da := q12Account(during)
		al, aa := q12Account(after)
		if dl != 1 || da != 1 || al != 0 || aa != 1 {
			t.Errorf("Close left OnState running: CallbacksLeftRunning, CallbacksAbandoned = %d, %d while it ran, %d, %d after it returned; want 1, 1 and 0, 1 (-1: no such field); the Logger received the \"left running\" warning: %v; DeliveryStats while it ran %+v, after it returned %+v",
				dl, da, al, aa, log.has("left running in application code"), during, after)
		}
	})
}
