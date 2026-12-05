// SPDX-License-Identifier: MIT

package edge

import (
	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/routine"
	"github.com/otfabric/go-sparkplugb/mqtt"
	"github.com/otfabric/go-sparkplugb/topic"
)

// The command lane (since v0.13.0). With Config.AuthorizeCommand, a command
// is not decided on the transport's goroutine: it goes to the command lane,
// a goroutine of the node that resolves its publisher and asks the decision
// within the DecisionTimeout, then starts the rebirth it asks for and queues
// its handler for the delivery worker. The commands that arrive meanwhile
// wait in the lane behind it, in order. So the transport's goroutine never
// waits for the application's code, nor for a decision, and a handler that
// blocks the delivery worker holds no decision.
//
// The lane is bounded: it holds at most sparkplugb.MaxQueuedForDecision
// commands and sparkplugb.MaxQueuedForDecisionBytes of payload. A command
// that finds no room is refused unasked (CommandDecisionFailed,
// sparkplugb.ErrDecisionBusy), as one that the decider has no room for is.

// laneCmd is a command that waits in the command lane.
type laneCmd struct {
	t       topic.Topic
	data    []byte
	resolve mqtt.ResolveFunc
	rep     CommandReport
}

// queueCommand queues c in the command lane, and starts the lane's
// goroutine when it has none; a command that finds no room is refused. On
// the transport's goroutine.
func (n *Node) queueCommand(c laneCmd) {
	n.laneMu.Lock()
	if len(n.lane) >= sparkplugb.MaxQueuedForDecision ||
		len(n.lane) > 0 && n.laneBytes+len(c.data) > sparkplugb.MaxQueuedForDecisionBytes {
		n.laneMu.Unlock()
		n.decider.Refuse()
		rep := c.rep
		rep.Outcome, rep.Err = CommandDecisionFailed, sparkplugb.ErrDecisionBusy
		n.cfg.Logger.Infof("%s %d refused: %v", c.t.Type, rep.ID, rep.Err)
		n.reportCommand(rep)
		return
	}
	n.lane = append(n.lane, c)
	n.laneBytes += len(c.data)
	start := !n.laneRunning
	n.laneRunning = true
	n.laneMu.Unlock()
	if start {
		n.owned.Go(func(*routine.Run) { n.runLane() })
	}
}

// runLane processes the commands of the lane, in order, until none waits.
func (n *Node) runLane() {
	for {
		n.laneMu.Lock()
		if len(n.lane) == 0 {
			n.lane = nil
			n.laneRunning = false
			if n.laneIdle.L != nil {
				n.laneIdle.Broadcast()
			}
			n.laneMu.Unlock()
			return
		}
		c := n.lane[0]
		n.lane[0] = laneCmd{}
		n.lane = n.lane[1:]
		n.laneBytes -= len(c.data)
		n.laneMu.Unlock()
		n.processCommand(c.t, c.data, c.resolve, c.rep)
	}
}

// waitLane returns once the command lane is empty: for the tests, which
// look at what a command did once it was delivered.
func (n *Node) waitLane() {
	n.laneMu.Lock()
	defer n.laneMu.Unlock()
	if n.laneIdle.L == nil {
		n.laneIdle.L = &n.laneMu
	}
	for n.laneRunning {
		n.laneIdle.Wait()
	}
}
