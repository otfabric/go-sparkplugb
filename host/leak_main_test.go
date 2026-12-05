// SPDX-License-Identifier: MIT

package host

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"go.uber.org/goleak"
)

// TestMain fails the test binary if a test left a runtime it made
// connected (leftConnected), or if a goroutine is still running after the
// tests finished (a Close that did not stop everything, or a runtime that
// kept a goroutine once disconnected).
func TestMain(m *testing.M) { goleak.VerifyTestMain(checkingConnected{m}) }

type checkingConnected struct{ *testing.M }

func (c checkingConnected) Run() int {
	code := c.M.Run()
	if left := leftConnected(); len(left) > 0 {
		fmt.Fprintf(os.Stderr, "FAIL: %d tests left a runtime they made connected; close it in t.Cleanup:\n\t%s\n",
			len(left), strings.Join(left, "\n\t"))
		code = 1
	}
	return code
}
