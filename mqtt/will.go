// SPDX-License-Identifier: MIT

package mqtt

import "context"

// WillDisconnecter is an optional capability of a Transport that can end its
// connection while asking the broker to publish the will: the DISCONNECT of
// MQTT 5.0 with reason code 0x04, "Disconnect with Will Message" (MQTT 5.0,
// 3.14.2.1). A DISCONNECT with reason code 0x00, which Disconnect sends,
// makes the broker discard the will (MQTT 5.0, 3.14.4; MQTT 3.1.1, 3.14.4).
//
// Sparkplug B 3.0 requires an edge node that sends a DISCONNECT over MQTT 5.0
// to set this reason code (tck-id-payloads-ndeath-will-message-publisher-
// disconnect-mqtt50, 6.4.25). The edge node uses it when its transport
// implements it; host applications and applications do not.
//
// DisconnectWithWill ends the connection as Disconnect does, with the same
// contract. When the connection cannot ask for the will, an MQTT 3.1.1
// connection for one, it returns an error that matches
// errors.ErrUnsupported and leaves the connection as it was: the caller then
// calls Disconnect. A nil error means the DISCONNECT was handed to the
// connection, not that the broker published the will: whether it does is
// the broker's, and a subscriber is the only one that can tell.
type WillDisconnecter interface {
	DisconnectWithWill(ctx context.Context) error
}
