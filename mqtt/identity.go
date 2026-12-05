// SPDX-License-Identifier: MIT

package mqtt

import (
	"context"

	sparkplugb "github.com/otfabric/go-sparkplugb"
)

// ResolveFunc resolves the publisher of the message it came with. The
// runtimes call it at most once per message, and only for a message they
// decide on or report the publisher of, once its topic and payload are
// valid; they never call it for the others. They call it on a goroutine of
// their own, within the deadline of their decision, never on the handler's
// goroutine: it may be called after the handler returned (since v0.13.0),
// and must be safe for that. It must return; a transport recovers a panic of
// its resolver and reports it as sparkplugb.IdentityFailed.
type ResolveFunc func() sparkplugb.PublisherIdentity

// IdentityHandler is a MessageHandler that may ask for the identity of the
// publisher of each message, through resolve. The payload is the handler's,
// as for a MessageHandler.
type IdentityHandler func(topic string, payload []byte, resolve ResolveFunc)

// IdentitySubscriber is an optional capability of a Transport that can tell
// who published a message, such as an MQTT 5 transport with a resolver of
// the application. The runtimes subscribe with SubscribeIdentity when their
// transport implements it, and with Subscribe otherwise, which leaves the
// publisher of every message sparkplugb.IdentityUnresolved. The
// subscription behaves as one of Subscribe in every other respect.
type IdentitySubscriber interface {
	SubscribeIdentity(ctx context.Context, topic string, qos byte, handler IdentityHandler) error
}
