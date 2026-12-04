// SPDX-License-Identifier: MIT

package host

import (
	"testing"

	"go.uber.org/goleak"
)

// TestMain fails the test binary if a goroutine is still running after the
// tests finished (a Close that did not stop everything, or a runtime that
// kept a goroutine once disconnected). The runtimes the tests left
// connected are closed first (closeConnected).
func TestMain(m *testing.M) { goleak.VerifyTestMain(closingConnected{m}) }

type closingConnected struct{ *testing.M }

func (c closingConnected) Run() int {
	code := c.M.Run()
	closeConnected()
	return code
}
