// SPDX-License-Identifier: MIT

// Package ident subscribes the runtimes of this module with the identity of
// the publishers of their messages, where the transport can tell it
// (mqtt.IdentitySubscriber).
package ident

import (
	"context"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/callback"
	"github.com/otfabric/go-sparkplugb/mqtt"
)

// Subscribe subscribes h on t: with SubscribeIdentity when t implements
// mqtt.IdentitySubscriber, and otherwise with Subscribe and a handler that
// calls h with a nil resolve.
func Subscribe(ctx context.Context, t mqtt.Transport, topic string, qos byte, h mqtt.IdentityHandler) error {
	if s, ok := t.(mqtt.IdentitySubscriber); ok {
		return s.SubscribeIdentity(ctx, topic, qos, h)
	}
	return t.Subscribe(ctx, topic, qos, func(topic string, payload []byte) { h(topic, payload, nil) })
}

// Resolve returns the identity resolve gives, or the zero PublisherIdentity
// (sparkplugb.IdentityUnresolved) when resolve is nil. A resolve that panics
// gives sparkplugb.IdentityFailed, and the panic is logged through l: a
// transport is to recover its resolver's panics, and the runtime does not
// count on it.
func Resolve(l sparkplugb.Logger, resolve mqtt.ResolveFunc) sparkplugb.PublisherIdentity {
	if resolve == nil {
		return sparkplugb.PublisherIdentity{}
	}
	var id sparkplugb.PublisherIdentity
	if fail := callback.Try("mqtt.ResolveFunc", func() { id = resolve() }); fail != nil {
		callback.Report(l, fail)
		return sparkplugb.PublisherIdentity{Result: sparkplugb.IdentityFailed, Err: fail}
	}
	return id
}
