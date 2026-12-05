// SPDX-License-Identifier: MIT

package edge

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-sparkplugb/mqtt"
	"github.com/otfabric/go-sparkplugb/payload"
	pb "github.com/otfabric/go-sparkplugb/proto"
	"github.com/otfabric/go-sparkplugb/topic"
)

type mockTransport struct {
	mu          sync.Mutex
	connected   bool
	published   []publishedMsg
	subscribed  []subscribedTopic
	handlers    map[string]mqtt.MessageHandler
	connectOpts mqtt.ConnectOpts
	connectErr  error
	failTopic   string        // Publish to a topic containing it fails
	holdTopic   string        // Publish to a topic containing it waits for release
	release     chan struct{} // closed to let the held publishes go on
	settles     []func()      // the delivery workers of the nodes on it
	unsettled   bool          // deliveries do not wait for them (unsettle)
}

// hold makes a Publish to a topic containing part wait until the returned
// function is called, so that a test can observe the node before the
// message reaches the transport.
func (m *mockTransport) hold(part string) (release func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.holdTopic, m.release = part, make(chan struct{})
	ch := m.release
	return sync.OnceFunc(func() { close(ch) })
}

type publishedMsg struct {
	Topic    string
	QoS      byte
	Retained bool
	Payload  []byte
}

type subscribedTopic struct {
	Topic string
	QoS   byte
}

func newMockTransport() *mockTransport {
	return &mockTransport{handlers: make(map[string]mqtt.MessageHandler)}
}

func (m *mockTransport) Connect(_ context.Context, opts mqtt.ConnectOpts) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.connectErr != nil {
		return m.connectErr
	}
	m.connected = true
	m.connectOpts = opts
	return nil
}

func (m *mockTransport) Publish(_ context.Context, t string, qos byte, retained bool, p []byte) error {
	m.mu.Lock()
	if m.holdTopic != "" && strings.Contains(t, m.holdTopic) {
		ch := m.release
		m.mu.Unlock()
		<-ch
		m.mu.Lock()
	}
	defer m.mu.Unlock()
	if !m.connected {
		return errors.New("not connected")
	}
	if m.failTopic != "" && strings.Contains(t, m.failTopic) {
		return errors.New("publish failed")
	}
	m.published = append(m.published, publishedMsg{t, qos, retained, p})
	return nil
}

func (m *mockTransport) Subscribe(_ context.Context, t string, qos byte, handler mqtt.MessageHandler) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.subscribed = append(m.subscribed, subscribedTopic{t, qos})
	m.handlers[t] = handler
	return nil
}

func (m *mockTransport) Disconnect(_ context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.connected = false
	return nil
}

func (m *mockTransport) deliver(topic string, data []byte) {
	m.mu.Lock()
	h := m.handlers[topic]
	m.mu.Unlock()
	if h != nil {
		h(topic, data)
		m.settleAll()
	}
}

func (m *mockTransport) getPublished() []publishedMsg {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]publishedMsg, len(m.published))
	copy(out, m.published)
	return out
}

func testConfig() Config {
	return Config{
		GroupID:    "testGroup",
		EdgeNodeID: "testNode",
		BrokerURL:  "tcp://localhost:1883",
	}
}

func TestConnectAndBirth(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)

	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}

	if n.State() != Online {
		t.Errorf("state = %s, want online", n.State())
	}

	if tr.connectOpts.WillQoS != 1 {
		t.Errorf("will QoS = %d, want 1", tr.connectOpts.WillQoS)
	}
	if tr.connectOpts.WillRetained {
		t.Error("will should not be retained")
	}
	if !tr.connectOpts.CleanSession {
		t.Error("clean session should be true")
	}

	willPayload, err := payload.Decode(tr.connectOpts.WillPayload)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, m := range willPayload.Metrics {
		if m.GetName() == "bdSeq" {
			found = true
		}
	}
	if !found {
		t.Error("Will payload missing bdSeq metric")
	}

	tempMetric, _ := payload.NewMetric("temperature", pb.DataType_Double, float64(22.5))
	if err := n.PublishBirth(ctx, []*pb.Payload_Metric{tempMetric}); err != nil {
		t.Fatal(err)
	}

	msgs := tr.getPublished()
	if len(msgs) != 1 {
		t.Fatalf("expected 1 published message, got %d", len(msgs))
	}

	expectedTopic := "spBv1.0/testGroup/NBIRTH/testNode"
	if msgs[0].Topic != expectedTopic {
		t.Errorf("topic = %q, want %q", msgs[0].Topic, expectedTopic)
	}
	if msgs[0].QoS != 0 {
		t.Errorf("QoS = %d, want 0", msgs[0].QoS)
	}
	if msgs[0].Retained {
		t.Error("NBIRTH should not be retained")
	}

	p, err := payload.Decode(msgs[0].Payload)
	if err != nil {
		t.Fatal(err)
	}
	if p.GetSeq() != 0 {
		t.Errorf("NBIRTH seq = %d, want 0", p.GetSeq())
	}
	if len(p.Metrics) != 3 {
		t.Fatalf("expected 3 metrics (bdSeq, Node Control/Rebirth, temperature), got %d", len(p.Metrics))
	}
	if r := p.Metrics[1]; r.GetName() != "Node Control/Rebirth" || r.GetBooleanValue() {
		t.Errorf("second NBIRTH metric = %v, want Node Control/Rebirth false", r)
	}
}

func TestBirthKeepsCallerRebirthMetric(t *testing.T) {
	tr := newMockTransport()
	n, _ := New(tr, testConfig())
	closeAtEnd(t, n)
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if err := n.PublishBirth(ctx, []*pb.Payload_Metric{payload.RebirthMetric(false)}); err != nil {
		t.Fatal(err)
	}
	p, err := payload.Decode(tr.getPublished()[0].Payload)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Metrics) != 2 {
		t.Fatalf("NBIRTH has %d metrics, want bdSeq and the caller's Node Control/Rebirth", len(p.Metrics))
	}
}

func TestSequenceNumbering(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)

	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}

	m, _ := payload.NewMetric("x", pb.DataType_Int32, int32(0))
	if err := n.PublishBirth(ctx, []*pb.Payload_Metric{m}); err != nil {
		t.Fatal(err)
	}

	dm, _ := payload.NewMetric("y", pb.DataType_Int32, int32(1))
	if err := n.PublishDeviceBirth(ctx, "dev1", []*pb.Payload_Metric{dm}); err != nil {
		t.Fatal(err)
	}
	if err := n.PublishNodeData(ctx, []*pb.Payload_Metric{m}); err != nil {
		t.Fatal(err)
	}
	if err := n.PublishDeviceData(ctx, "dev1", []*pb.Payload_Metric{dm}); err != nil {
		t.Fatal(err)
	}

	msgs := tr.getPublished()
	expectedSeqs := []uint64{0, 1, 2, 3}
	for i, expected := range expectedSeqs {
		p, err := payload.Decode(msgs[i].Payload)
		if err != nil {
			t.Fatal(err)
		}
		if p.GetSeq() != expected {
			t.Errorf("msg[%d] seq = %d, want %d", i, p.GetSeq(), expected)
		}
	}
}

func TestSequenceWrapping(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)

	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}

	m, _ := payload.NewMetric("x", pb.DataType_Int32, int32(0))
	if err := n.PublishBirth(ctx, []*pb.Payload_Metric{m}); err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 255; i++ {
		if err := n.PublishNodeData(ctx, []*pb.Payload_Metric{m}); err != nil {
			t.Fatal(err)
		}
	}

	if err := n.PublishNodeData(ctx, []*pb.Payload_Metric{m}); err != nil {
		t.Fatal(err)
	}

	if n.Seq() != 0 {
		t.Errorf("seq after wrap = %d, want 0", n.Seq())
	}
}

func TestBdSeqIncrementsOnReconnect(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)

	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	first := n.BdSeq()

	if err := n.Disconnect(ctx); err != nil {
		t.Fatal(err)
	}

	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	second := n.BdSeq()

	if second != (first+1)%256 {
		t.Errorf("bdSeq = %d, want %d", second, (first+1)%256)
	}
}

func TestDisconnectPublishesNDEATH(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}

	m, _ := payload.NewMetric("x", pb.DataType_Int32, int32(0))
	if err := n.PublishBirth(ctx, []*pb.Payload_Metric{m}); err != nil {
		t.Fatal(err)
	}

	if err := n.Disconnect(ctx); err != nil {
		t.Fatal(err)
	}

	msgs := tr.getPublished()
	last := msgs[len(msgs)-1]
	expectedTopic := "spBv1.0/testGroup/NDEATH/testNode"
	if last.Topic != expectedTopic {
		t.Errorf("last published topic = %q, want %q", last.Topic, expectedTopic)
	}
	if last.QoS != 1 {
		t.Errorf("NDEATH QoS = %d, want 1", last.QoS)
	}
}

func TestRebirthCommand(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)

	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}

	m, _ := payload.NewMetric("x", pb.DataType_Int32, int32(0))
	if err := n.PublishBirth(ctx, []*pb.Payload_Metric{m}); err != nil {
		t.Fatal(err)
	}

	beforeCount := len(tr.getPublished())

	rebirthPayload := &pb.Payload{
		Metrics: []*pb.Payload_Metric{payload.RebirthMetric(true)},
	}
	b, _ := payload.Encode(rebirthPayload)

	ncmdTopic := topic.ForNCMD("testGroup", "testNode")
	tr.deliver(ncmdTopic, b)

	// Auto-rebirth runs in a goroutine; wait briefly for it to complete
	for i := 0; i < 50; i++ {
		msgs := tr.getPublished()
		if len(msgs) > beforeCount {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	msgs := tr.getPublished()
	if len(msgs) <= beforeCount {
		t.Fatal("expected auto-rebirth to publish NBIRTH")
	}
	rebirthMsg := msgs[beforeCount]
	if rebirthMsg.Topic != "spBv1.0/testGroup/NBIRTH/testNode" {
		t.Errorf("rebirth topic = %q, want NBIRTH", rebirthMsg.Topic)
	}
	p, _ := payload.Decode(rebirthMsg.Payload)
	if p.GetSeq() != 0 {
		t.Errorf("rebirth seq = %d, want 0", p.GetSeq())
	}
}

func TestRebirthWithDevices(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)

	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}

	m, _ := payload.NewMetric("x", pb.DataType_Int32, int32(0))
	if err := n.PublishBirth(ctx, []*pb.Payload_Metric{m}); err != nil {
		t.Fatal(err)
	}

	dm, _ := payload.NewMetric("y", pb.DataType_Int32, int32(1))
	if err := n.PublishDeviceBirth(ctx, "dev1", []*pb.Payload_Metric{dm}); err != nil {
		t.Fatal(err)
	}

	beforeCount := len(tr.getPublished())

	if err := n.Rebirth(ctx); err != nil {
		t.Fatal(err)
	}

	msgs := tr.getPublished()
	rebirthMsgs := msgs[beforeCount:]
	if len(rebirthMsgs) < 2 {
		t.Fatalf("expected at least 2 rebirth messages (NBIRTH + DBIRTH), got %d", len(rebirthMsgs))
	}
	if rebirthMsgs[0].Topic != "spBv1.0/testGroup/NBIRTH/testNode" {
		t.Errorf("first rebirth msg topic = %q, want NBIRTH", rebirthMsgs[0].Topic)
	}
	if rebirthMsgs[1].Topic != "spBv1.0/testGroup/DBIRTH/testNode/dev1" {
		t.Errorf("second rebirth msg topic = %q, want DBIRTH/dev1", rebirthMsgs[1].Topic)
	}
}

// TestRebirthDeviceOrder: a rebirth publishes the DBIRTHs in the order the
// devices were first born, with consecutive seqs, and leaves out a dead one.
func TestRebirthDeviceOrder(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if err := n.PublishBirth(ctx, nil); err != nil {
		t.Fatal(err)
	}
	ids := []string{"pump1", "meter1", "valve7", "a", "zz", "dev10", "dev2", "m"}
	for i, id := range ids {
		m, _ := payload.NewMetric("v", pb.DataType_Int32, int32(i))
		if err := n.PublishDeviceBirth(ctx, id, []*pb.Payload_Metric{m}); err != nil {
			t.Fatal(err)
		}
	}
	if err := n.PublishDeviceDeath(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	// Born again later: keeps its place.
	m, _ := payload.NewMetric("v", pb.DataType_Int32, int32(99))
	if err := n.PublishDeviceBirth(ctx, "meter1", []*pb.Payload_Metric{m}); err != nil {
		t.Fatal(err)
	}
	want := []string{"pump1", "meter1", "valve7", "zz", "dev10", "dev2", "m"}
	for round := 0; round < 20; round++ {
		before := len(tr.getPublished())
		if err := n.Rebirth(ctx); err != nil {
			t.Fatal(err)
		}
		msgs := tr.getPublished()[before:]
		if len(msgs) != 1+len(want) {
			t.Fatalf("round %d: %d messages, want %d", round, len(msgs), 1+len(want))
		}
		for i, id := range want {
			msg := msgs[1+i]
			if topic := "spBv1.0/testGroup/DBIRTH/testNode/" + id; msg.Topic != topic {
				t.Fatalf("round %d: DBIRTH %d is %q, want %q", round, i, msg.Topic, topic)
			}
			p, err := payload.Decode(msg.Payload)
			if err != nil {
				t.Fatal(err)
			}
			if p.GetSeq() != uint64(1+i) {
				t.Errorf("round %d: %s seq %d, want %d", round, id, p.GetSeq(), 1+i)
			}
		}
	}
}

// TestRebirthPublishErrors: a failed NBIRTH or DBIRTH ends the rebirth with
// an error that names it.
func TestRebirthPublishErrors(t *testing.T) {
	for _, c := range []struct{ fail, want string }{
		{"/NBIRTH/", "rebirth NBIRTH"},
		{"/DBIRTH/testNode/dev2", "rebirth DBIRTH dev2"},
	} {
		tr := newMockTransport()
		n, err := New(tr, testConfig())
		if err != nil {
			t.Fatal(err)
		}
		closeAtEnd(t, n)
		ctx := context.Background()
		if err := n.Connect(ctx); err != nil {
			t.Fatal(err)
		}
		if err := n.PublishBirth(ctx, nil); err != nil {
			t.Fatal(err)
		}
		for _, id := range []string{"dev1", "dev2", "dev3"} {
			if err := n.PublishDeviceBirth(ctx, id, nil); err != nil {
				t.Fatal(err)
			}
		}
		tr.mu.Lock()
		tr.failTopic = c.fail
		tr.mu.Unlock()
		before := len(tr.getPublished())
		err = n.Rebirth(ctx)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: error %v, want %q", c.fail, err, c.want)
		}
		for _, m := range tr.getPublished()[before:] {
			if strings.HasSuffix(m.Topic, "/dev3") {
				t.Errorf("%s: dev3 born after the failure", c.fail)
			}
		}
	}
}

func TestRebirthNotOnline(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	err = n.Rebirth(context.Background())
	if !errors.Is(err, ErrNotConnected) {
		t.Errorf("expected ErrNotConnected, got %v", err)
	}
}

func TestPublishBeforeBirth(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)

	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}

	m, _ := payload.NewMetric("x", pb.DataType_Int32, int32(0))
	err = n.PublishNodeData(ctx, []*pb.Payload_Metric{m})
	if !errors.Is(err, ErrNoBirth) {
		t.Errorf("expected ErrNoBirth, got %v", err)
	}
}

func TestPrimaryHostWait(t *testing.T) {
	tr := newMockTransport()
	cfg := testConfig()
	cfg.PrimaryHostID = "myHost"
	n, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)

	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}

	if n.State() != WaitingForPrimaryHost {
		t.Errorf("state = %s, want waiting_for_primary_host", n.State())
	}

	stateTopic := topic.ForState("myHost")
	sp := statePayload{Online: true, Timestamp: 1234567890}
	b, _ := json.Marshal(sp)
	tr.deliver(stateTopic, b)

	if n.State() != Online {
		t.Errorf("state = %s, want online", n.State())
	}
}

func TestDeviceDeath(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)

	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}

	m, _ := payload.NewMetric("x", pb.DataType_Int32, int32(0))
	if err := n.PublishBirth(ctx, []*pb.Payload_Metric{m}); err != nil {
		t.Fatal(err)
	}

	dm, _ := payload.NewMetric("y", pb.DataType_Int32, int32(1))
	if err := n.PublishDeviceBirth(ctx, "dev1", []*pb.Payload_Metric{dm}); err != nil {
		t.Fatal(err)
	}

	if err := n.PublishDeviceDeath(ctx, "dev1"); err != nil {
		t.Fatal(err)
	}

	msgs := tr.getPublished()
	last := msgs[len(msgs)-1]
	if last.Topic != "spBv1.0/testGroup/DDEATH/testNode/dev1" {
		t.Errorf("topic = %q", last.Topic)
	}
}

func TestStateTransitions(t *testing.T) {
	var transitions []string
	tr := newMockTransport()
	cfg := testConfig()
	cfg.OnState = func(old, new State) {
		transitions = append(transitions, old.String()+"->"+new.String())
	}
	n, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	_ = n.Connect(ctx)
	_ = n.Disconnect(ctx)

	expected := []string{
		"disconnected->connecting",
		"connecting->subscribing",
		"subscribing->online",
		"online->disconnected",
	}
	if len(transitions) != len(expected) {
		t.Fatalf("transitions = %v, want %v", transitions, expected)
	}
	for i, e := range expected {
		if transitions[i] != e {
			t.Errorf("transition[%d] = %s, want %s", i, transitions[i], e)
		}
	}
}

func TestCloseIsIdempotent(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	_ = n.Connect(ctx)
	_ = n.Close(ctx)
	_ = n.Close(ctx)

	if n.State() != Closed {
		t.Errorf("state = %s, want closed", n.State())
	}
}

func TestConnectAfterClose(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	_ = n.Close(ctx)

	err = n.Connect(ctx)
	if !errors.Is(err, ErrClosed) {
		t.Errorf("expected ErrClosed, got %v", err)
	}
}

func TestSubscriptions(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)

	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}

	if len(tr.subscribed) < 2 {
		t.Fatalf("expected at least 2 subscriptions, got %d", len(tr.subscribed))
	}

	ncmd := tr.subscribed[0]
	if ncmd.Topic != "spBv1.0/testGroup/NCMD/testNode" {
		t.Errorf("NCMD subscription = %q", ncmd.Topic)
	}
	if ncmd.QoS != 1 {
		t.Errorf("NCMD QoS = %d, want 1", ncmd.QoS)
	}
}

func TestConnectFailure(t *testing.T) {
	tr := newMockTransport()
	tr.connectErr = errors.New("connection refused")
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	err = n.Connect(ctx)
	if err == nil {
		t.Fatal("expected error on connect failure")
	}
	if n.State() != Disconnected {
		t.Errorf("state = %s, want disconnected after failure", n.State())
	}
}

func TestBdSeqMatchesBetweenWillAndBirth(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)

	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}

	willP, err := payload.Decode(tr.connectOpts.WillPayload)
	if err != nil {
		t.Fatal(err)
	}
	var willBdSeq uint64
	for _, m := range willP.Metrics {
		if m.GetName() == "bdSeq" {
			willBdSeq = m.GetLongValue()
		}
	}

	m, _ := payload.NewMetric("x", pb.DataType_Int32, int32(0))
	if err := n.PublishBirth(ctx, []*pb.Payload_Metric{m}); err != nil {
		t.Fatal(err)
	}

	msgs := tr.getPublished()
	birthP, err := payload.Decode(msgs[0].Payload)
	if err != nil {
		t.Fatal(err)
	}
	var birthBdSeq uint64
	for _, m := range birthP.Metrics {
		if m.GetName() == "bdSeq" {
			birthBdSeq = m.GetLongValue()
		}
	}

	if willBdSeq != birthBdSeq {
		t.Errorf("Will bdSeq=%d != NBIRTH bdSeq=%d", willBdSeq, birthBdSeq)
	}
}

func TestNDeathHasNoSeq(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)

	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}

	willP, err := payload.Decode(tr.connectOpts.WillPayload)
	if err != nil {
		t.Fatal(err)
	}
	if willP.Seq != nil {
		t.Errorf("NDEATH should not contain seq, got %d", willP.GetSeq())
	}
}

func TestNewValidation(t *testing.T) {
	tr := newMockTransport()

	_, err := New(tr, Config{})
	if err == nil {
		t.Error("expected error for empty config")
	}

	_, err = New(tr, Config{GroupID: "g", EdgeNodeID: "n"})
	if err == nil {
		t.Error("expected error for missing broker URL")
	}
}

func TestNewWithServerURLs(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, Config{
		GroupID:    "g",
		EdgeNodeID: "n",
		ServerURLs: []string{"tcp://broker1:1883", "tcp://broker2:1883"},
	})
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if tr.connectOpts.BrokerURL != "tcp://broker1:1883" {
		t.Errorf("broker = %q, want first ServerURL", tr.connectOpts.BrokerURL)
	}
}

func TestStateStringUnknown(t *testing.T) {
	s := State(99)
	if s.String() != "unknown" {
		t.Errorf("State(99).String() = %q, want unknown", s.String())
	}
}

func TestConnectBdSeqLoadError(t *testing.T) {
	tr := newMockTransport()
	cfg := testConfig()
	cfg.BdSeqStore = &failBdSeqStore{loadErr: errors.New("disk fail")}
	n, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	err = n.Connect(context.Background())
	if err == nil || n.State() != Disconnected {
		t.Errorf("expected error and Disconnected state, got err=%v state=%s", err, n.State())
	}
}

func TestConnectBdSeqStoreError(t *testing.T) {
	tr := newMockTransport()
	cfg := testConfig()
	cfg.BdSeqStore = &failBdSeqStore{storeErr: errors.New("disk fail")}
	n, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	err = n.Connect(context.Background())
	if err == nil || n.State() != Disconnected {
		t.Errorf("expected error and Disconnected state, got err=%v state=%s", err, n.State())
	}
}

type failBdSeqStore struct {
	loadErr  error
	storeErr error
}

func (f *failBdSeqStore) Load() (uint64, error) { return 0, f.loadErr }
func (f *failBdSeqStore) Store(uint64) error    { return f.storeErr }

func TestSubscribeNCMDFailure(t *testing.T) {
	tr := &failSubscribeTransport{mockTransport: newMockTransport(), failTopic: "spBv1.0/testGroup/NCMD/testNode"}
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	err = n.Connect(context.Background())
	if err == nil {
		t.Error("expected subscribe NCMD error")
	}
}

func TestSubscribeDCMDFailure(t *testing.T) {
	tr := &failSubscribeTransport{mockTransport: newMockTransport(), failTopic: "spBv1.0/testGroup/DCMD/testNode/+"}
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	err = n.Connect(context.Background())
	if err == nil {
		t.Error("expected subscribe DCMD error")
	}
}

func TestSubscribeSTATEFailure(t *testing.T) {
	tr := &failSubscribeTransport{mockTransport: newMockTransport(), failTopic: "spBv1.0/STATE/myHost"}
	cfg := testConfig()
	cfg.PrimaryHostID = "myHost"
	n, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	err = n.Connect(context.Background())
	if err == nil {
		t.Error("expected subscribe STATE error")
	}
}

type failSubscribeTransport struct {
	*mockTransport
	failTopic string
}

func (f *failSubscribeTransport) Subscribe(_ context.Context, t string, qos byte, handler mqtt.MessageHandler) error {
	if t == f.failTopic {
		return errors.New("subscribe failed")
	}
	return f.mockTransport.Subscribe(context.Background(), t, qos, handler)
}

func TestHandleUnparseableTopic(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	// Deliver to NCMD handler with a bad topic string — should not panic
	ncmdTopic := topic.ForNCMD("testGroup", "testNode")
	tr.mu.Lock()
	h := tr.handlers[ncmdTopic]
	tr.mu.Unlock()
	h("bad-topic", []byte("not-protobuf"))
}

func TestHandleMalformedPayload(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	ncmdTopic := topic.ForNCMD("testGroup", "testNode")
	tr.deliver(ncmdTopic, []byte{0xFF, 0xFF, 0xFF})
}

func TestHandleDCMD(t *testing.T) {
	tr := newMockTransport()
	var dcmdCalled bool
	cfg := testConfig()
	cfg.OnDeviceCmd = func(deviceID string, metrics []*pb.Payload_Metric) {
		dcmdCalled = true
		if deviceID != "dev1" {
			t.Errorf("deviceID = %q, want dev1", deviceID)
		}
	}
	n, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}

	m, _ := payload.NewMetric("setpoint", pb.DataType_Double, float64(42.0))
	p := &pb.Payload{Metrics: []*pb.Payload_Metric{m}}
	b, _ := payload.Encode(p)

	dcmdTopic := topic.Topic{GroupID: "testGroup", Type: topic.DCMD, EdgeNodeID: "testNode", DeviceID: "dev1"}.String()
	tr.mu.Lock()
	h := tr.handlers["spBv1.0/testGroup/DCMD/testNode/+"]
	tr.mu.Unlock()
	h(dcmdTopic, b)
	tr.settleAll()

	if !dcmdCalled {
		t.Error("OnDeviceCmd not called")
	}
}

func TestNCMDNonRebirth(t *testing.T) {
	tr := newMockTransport()
	var cmdCalled bool
	cfg := testConfig()
	cfg.OnNodeCmd = func(deviceID string, metrics []*pb.Payload_Metric) {
		cmdCalled = true
	}
	n, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}

	m, _ := payload.NewMetric("setpoint", pb.DataType_Double, float64(42.0))
	p := &pb.Payload{Metrics: []*pb.Payload_Metric{m}}
	b, _ := payload.Encode(p)
	ncmdTopic := topic.ForNCMD("testGroup", "testNode")
	tr.deliver(ncmdTopic, b)

	if !cmdCalled {
		t.Error("OnNodeCmd not called for non-rebirth NCMD")
	}
}

func TestStaleConnectionGeneration(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}

	// Capture old handler
	ncmdTopic := topic.ForNCMD("testGroup", "testNode")
	tr.mu.Lock()
	oldHandler := tr.handlers[ncmdTopic]
	tr.mu.Unlock()

	// Reconnect — bumps generation
	if err := n.Disconnect(ctx); err != nil {
		t.Fatal(err)
	}
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}

	m, _ := payload.NewMetric("x", pb.DataType_Int32, int32(0))
	if err := n.PublishBirth(ctx, []*pb.Payload_Metric{m}); err != nil {
		t.Fatal(err)
	}

	// Deliver via old handler — should be ignored (stale gen)
	rebirthPayload := &pb.Payload{
		Metrics: []*pb.Payload_Metric{payload.RebirthMetric(true)},
	}
	b, _ := payload.Encode(rebirthPayload)
	oldHandler(ncmdTopic, b)

	n.mu.Lock()
	born := n.born
	n.mu.Unlock()
	if !born {
		t.Error("stale handler should not have reset born flag")
	}
}

func TestPrimaryHostGoesOffline(t *testing.T) {
	tr := newMockTransport()
	cfg := testConfig()
	cfg.PrimaryHostID = "myHost"
	n, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}

	stateTopic := topic.ForState("myHost")
	// Go online
	b, _ := json.Marshal(statePayload{Online: true, Timestamp: 1})
	tr.deliver(stateTopic, b)
	if n.State() != Online {
		t.Fatalf("state = %s, want online", n.State())
	}

	m, _ := payload.NewMetric("x", pb.DataType_Int32, int32(0))
	if err := n.PublishBirth(ctx, []*pb.Payload_Metric{m}); err != nil {
		t.Fatal(err)
	}

	// Host goes offline: the node publishes NDEATH, disconnects, connects
	// again (the same server: it has only one) and waits for the host.
	b, _ = json.Marshal(statePayload{Online: false, Timestamp: 2})
	tr.deliver(stateTopic, b)
	waitState(t, n, WaitingForPrimaryHost)
	// The state is WaitingForPrimaryHost before the walk subscribes to the
	// STATE on its connection: wait for the walk to end, or the STATE below
	// can reach only the connection before it.
	eventually(t, "the end of the walk", func() bool { return walkDone(n) })
	if !publishedTo(tr, "spBv1.0/testGroup/NDEATH/testNode") {
		t.Error("no NDEATH before the disconnect")
	}
	n.mu.Lock()
	born := n.born
	n.mu.Unlock()
	if born {
		t.Error("born should be false after host goes offline")
	}

	// The host is back: the node is online again and can be born.
	b, _ = json.Marshal(statePayload{Online: true, Timestamp: 3})
	tr.deliver(stateTopic, b)
	if n.State() != Online {
		t.Fatalf("state = %s, want online", n.State())
	}
	if err := n.PublishBirth(ctx, []*pb.Payload_Metric{m}); err != nil {
		t.Fatal(err)
	}
}

// TestPrimaryHostStaleOffline checks that an offline STATE older than the
// last online one is ignored: it ends an earlier session of the host.
func TestPrimaryHostStaleOffline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := newMockTransport()
		cfg := testConfig()
		cfg.PrimaryHostID = "myHost"
		n, err := New(tr, cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := n.Connect(context.Background()); err != nil {
			t.Fatal(err)
		}
		defer n.Close(context.Background())
		stateTopic := topic.ForState("myHost")
		b, _ := json.Marshal(statePayload{Online: true, Timestamp: 5})
		tr.deliver(stateTopic, b)
		b, _ = json.Marshal(statePayload{Online: false, Timestamp: 4})
		tr.deliver(stateTopic, b)
		synctest.Wait() // a walk to another server, were the STATE taken
		if n.State() != Online {
			t.Errorf("state = %s, want online after a stale offline STATE", n.State())
		}
		if publishedTo(tr, "spBv1.0/testGroup/NDEATH/testNode") {
			t.Error("NDEATH after a stale offline STATE")
		}
	})
}

func waitState(t *testing.T, n *Node, want State) {
	t.Helper()
	for i := 0; i < 200 && n.State() != want; i++ {
		time.Sleep(5 * time.Millisecond)
	}
	if n.State() != want {
		t.Fatalf("state = %s, want %s", n.State(), want)
	}
}

func publishedTo(tr *mockTransport, topic string) bool {
	for _, m := range tr.getPublished() {
		if m.Topic == topic {
			return true
		}
	}
	return false
}

func TestHandleMalformedStatePayload(t *testing.T) {
	tr := newMockTransport()
	cfg := testConfig()
	cfg.PrimaryHostID = "myHost"
	n, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}

	stateTopic := topic.ForState("myHost")
	tr.deliver(stateTopic, []byte("not-json"))

	if n.State() != WaitingForPrimaryHost {
		t.Errorf("state = %s, want waiting_for_primary_host after malformed STATE", n.State())
	}
}

func TestPublishBirthNotOnline(t *testing.T) {
	tr := newMockTransport()
	cfg := testConfig()
	cfg.PrimaryHostID = "myHost"
	n, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}

	m, _ := payload.NewMetric("x", pb.DataType_Int32, int32(0))
	err = n.PublishBirth(ctx, []*pb.Payload_Metric{m})
	if !errors.Is(err, ErrNotConnected) {
		t.Errorf("expected ErrNotConnected while waiting for host, got %v", err)
	}
}

func TestPublishDeviceDataBeforeBirth(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}

	m, _ := payload.NewMetric("x", pb.DataType_Int32, int32(0))
	err = n.PublishDeviceData(ctx, "dev1", []*pb.Payload_Metric{m})
	if !errors.Is(err, ErrNoBirth) {
		t.Errorf("expected ErrNoBirth, got %v", err)
	}
}

func TestPublishDeviceDeathBeforeBirth(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}

	err = n.PublishDeviceDeath(ctx, "dev1")
	if !errors.Is(err, ErrNoBirth) {
		t.Errorf("expected ErrNoBirth, got %v", err)
	}
}

func TestPublishDeviceBirthBeforeBirth(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}

	m, _ := payload.NewMetric("x", pb.DataType_Int32, int32(0))
	err = n.PublishDeviceBirth(ctx, "dev1", []*pb.Payload_Metric{m})
	if !errors.Is(err, ErrNoBirth) {
		t.Errorf("expected ErrNoBirth, got %v", err)
	}
}

func TestDisconnectWhenAlreadyDisconnected(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Disconnect(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestWithLogger(t *testing.T) {
	tr := newMockTransport()
	cfg := testConfig()
	cfg.Logger = &testLogger{}
	n, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}

	// Trigger logger paths: malformed topic, malformed payload, rebirth
	ncmdTopic := topic.ForNCMD("testGroup", "testNode")
	tr.mu.Lock()
	h := tr.handlers[ncmdTopic]
	tr.mu.Unlock()
	h("bad-topic", []byte{})
	h(ncmdTopic, []byte{0xFF, 0xFF})

	rebirthPayload := &pb.Payload{Metrics: []*pb.Payload_Metric{payload.RebirthMetric(true)}}
	b, _ := payload.Encode(rebirthPayload)
	h(ncmdTopic, b)
}

type testLogger struct{}

func (l *testLogger) Debugf(format string, args ...any) {}
func (l *testLogger) Infof(format string, args ...any)  {}
func (l *testLogger) Warnf(format string, args ...any)  {}
func (l *testLogger) Errorf(format string, args ...any) {}

func TestAliasTracking(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}

	alias := uint64(1)
	m := &pb.Payload_Metric{
		Name:     strPtr("temperature"),
		Alias:    &alias,
		Datatype: dtPtr(pb.DataType_Double),
	}
	if err := n.PublishBirth(ctx, []*pb.Payload_Metric{m}); err != nil {
		t.Fatal(err)
	}

	name, ok := n.ResolveAlias(1)
	if !ok || name != "temperature" {
		t.Errorf("ResolveAlias(1) = %q, %v; want temperature, true", name, ok)
	}

	_, ok = n.ResolveAlias(999)
	if ok {
		t.Error("expected unknown alias to return false")
	}
}

func TestDeviceAliasTracking(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}

	m, _ := payload.NewMetric("x", pb.DataType_Int32, int32(0))
	if err := n.PublishBirth(ctx, []*pb.Payload_Metric{m}); err != nil {
		t.Fatal(err)
	}

	alias := uint64(10)
	dm := &pb.Payload_Metric{
		Name:     strPtr("sensor"),
		Alias:    &alias,
		Datatype: dtPtr(pb.DataType_Float),
	}
	if err := n.PublishDeviceBirth(ctx, "dev1", []*pb.Payload_Metric{dm}); err != nil {
		t.Fatal(err)
	}

	name, ok := n.ResolveAlias(10)
	if !ok || name != "sensor" {
		t.Errorf("ResolveAlias(10) = %q, %v; want sensor, true", name, ok)
	}
}

func strPtr(s string) *string      { return &s }
func dtPtr(dt pb.DataType) *uint32 { v := uint32(dt); return &v }

func TestServerWalking(t *testing.T) {
	tr := newMockTransport()
	cfg := Config{
		GroupID:       "g",
		EdgeNodeID:    "n",
		PrimaryHostID: "myHost",
		ServerURLs:    []string{"tcp://broker1:1883", "tcp://broker2:1883", "tcp://broker3:1883"},
	}
	n, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if tr.connectOpts.BrokerURL != "tcp://broker1:1883" {
		t.Errorf("initial broker = %q, want broker1", tr.connectOpts.BrokerURL)
	}

	// Bring host online, then take it offline to trigger walk
	stateTopic := topic.ForState("myHost")
	b, _ := json.Marshal(statePayload{Online: true, Timestamp: 1})
	tr.deliver(stateTopic, b)
	if n.State() != Online {
		t.Fatalf("state = %s, want online", n.State())
	}

	// Host goes offline — walkServers runs in a goroutine
	b, _ = json.Marshal(statePayload{Online: false, Timestamp: 2})
	tr.deliver(stateTopic, b)

	// Wait for walk goroutine to reconnect
	for i := 0; i < 50; i++ {
		tr.mu.Lock()
		url := tr.connectOpts.BrokerURL
		tr.mu.Unlock()
		if url == "tcp://broker2:1883" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	tr.mu.Lock()
	url := tr.connectOpts.BrokerURL
	tr.mu.Unlock()
	if url != "tcp://broker2:1883" {
		t.Errorf("after walk, broker = %q, want broker2", url)
	}
}

func TestServerWalkingSingleServer(t *testing.T) {
	tr := newMockTransport()
	cfg := Config{
		GroupID:       "g",
		EdgeNodeID:    "n",
		PrimaryHostID: "myHost",
		ServerURLs:    []string{"tcp://broker1:1883"},
	}
	n, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}

	stateTopic := topic.ForState("myHost")
	b, _ := json.Marshal(statePayload{Online: true, Timestamp: 1})
	tr.deliver(stateTopic, b)

	b, _ = json.Marshal(statePayload{Online: false, Timestamp: 2})
	tr.deliver(stateTopic, b)

	// Single server: the walk comes back to it and waits for the host.
	waitState(t, n, WaitingForPrimaryHost)
	tr.mu.Lock()
	url := tr.connectOpts.BrokerURL
	tr.mu.Unlock()
	if url != "tcp://broker1:1883" {
		t.Errorf("after walk, broker = %q, want broker1", url)
	}
}

func TestStampMetricsOnPublish(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}

	// Create metric WITHOUT a timestamp
	m := &pb.Payload_Metric{
		Name:     strPtr("temperature"),
		Datatype: dtPtr(pb.DataType_Double),
		Value:    &pb.Payload_Metric_DoubleValue{DoubleValue: 22.5},
	}
	if m.Timestamp != nil {
		t.Fatal("precondition: metric should have no timestamp")
	}

	if err := n.PublishBirth(ctx, []*pb.Payload_Metric{m}); err != nil {
		t.Fatal(err)
	}

	// The metric should now have a timestamp set by StampMetrics
	if m.Timestamp == nil {
		t.Error("StampMetrics should have set a timestamp on the metric")
	}
}

func TestDeviceDeathUnknownDevice(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	m, _ := payload.NewMetric("x", pb.DataType_Int32, int32(0))
	if err := n.PublishBirth(ctx, []*pb.Payload_Metric{m}); err != nil {
		t.Fatal(err)
	}
	// Publish device death for a device that was never born — should not panic
	if err := n.PublishDeviceDeath(ctx, "unknown_device"); err != nil {
		t.Fatal(err)
	}
}

func TestConnectionLost(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	staleLost := tr.connectOpts.OnConnectionLost

	_ = n.Disconnect(ctx)
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	staleLost(mqtt.ErrConnectionLost)
	if n.State() != Online {
		t.Fatalf("stale callback changed state to %s", n.State())
	}

	tr.connectOpts.OnConnectionLost(mqtt.ErrConnectionLost)
	if n.State() != Disconnected {
		t.Fatalf("state = %s, want disconnected", n.State())
	}
	tr.connectOpts.OnConnectionLost(mqtt.ErrConnectionLost)
	if err := n.PublishNodeData(ctx, nil); err == nil {
		t.Fatal("publish after connection loss should fail")
	}
	if err := n.Connect(ctx); err != nil {
		t.Fatalf("reconnect: %v", err)
	}
	if n.State() != Online {
		t.Fatalf("state after reconnect = %s, want online", n.State())
	}
}

func TestRebirthPublishesCurrentValues(t *testing.T) {
	tr := newMockTransport()
	n, _ := New(tr, testConfig())
	closeAtEnd(t, n)
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	x, _ := payload.NewMetricWithAlias("x", 1, pb.DataType_Int32, int32(0))
	if err := n.PublishBirth(ctx, []*pb.Payload_Metric{x}); err != nil {
		t.Fatal(err)
	}
	y, _ := payload.NewMetric("y", pb.DataType_Double, float64(1))
	if err := n.PublishDeviceBirth(ctx, "dev1", []*pb.Payload_Metric{y}); err != nil {
		t.Fatal(err)
	}
	// Node data by alias only, device data by name.
	nx, _ := payload.NewAliasMetric(1, pb.DataType_Int32, int32(7))
	if err := n.PublishNodeData(ctx, []*pb.Payload_Metric{nx}); err != nil {
		t.Fatal(err)
	}
	ny, _ := payload.NewMetric("y", pb.DataType_Double, float64(2.5))
	if err := n.PublishDeviceData(ctx, "dev1", []*pb.Payload_Metric{ny}); err != nil {
		t.Fatal(err)
	}
	before := len(tr.getPublished())
	if err := n.Rebirth(ctx); err != nil {
		t.Fatal(err)
	}
	msgs := tr.getPublished()[before:]
	nb, _ := payload.Decode(msgs[0].Payload)
	var got *pb.Payload_Metric
	for _, m := range nb.Metrics {
		if m.GetName() == "x" {
			got = m
		}
	}
	if got == nil || got.GetAlias() != 1 || got.GetIntValue() != 7 || pb.DataType(got.GetDatatype()) != pb.DataType_Int32 {
		t.Errorf("NBIRTH of the rebirth has x = %v, want alias 1, Int32 7", got)
	}
	db, _ := payload.Decode(msgs[1].Payload)
	if v := db.Metrics[0]; v.GetName() != "y" || v.GetDoubleValue() != 2.5 {
		t.Errorf("DBIRTH of the rebirth has %v, want y = 2.5", v)
	}
}

// retainedTransport delivers the retained STATE of the primary host while
// Subscribe is still running, as a fast broker does.
type retainedTransport struct{ *mockTransport }

func (r retainedTransport) Subscribe(ctx context.Context, t string, qos byte, h mqtt.MessageHandler) error {
	if err := r.mockTransport.Subscribe(ctx, t, qos, h); err != nil {
		return err
	}
	if strings.HasPrefix(t, "spBv1.0/STATE/") {
		h(t, []byte(`{"online":true,"timestamp":1}`))
	}
	return nil
}

func TestPrimaryHostStateDuringSubscribe(t *testing.T) {
	cfg := testConfig()
	cfg.PrimaryHostID = "scada"
	n, _ := New(retainedTransport{newMockTransport()}, cfg)
	closeAtEnd(t, n)
	if err := n.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n.State() != Online {
		t.Fatalf("state %s: the retained STATE online arrived during Subscribe and must count", n.State())
	}
}

// retainingTransport keeps the last retained message of each topic and
// delivers it when a handler subscribes to that topic, before Subscribe
// returns, as a broker does with the primary host's STATE (Sparkplug B
// 3.0: QoS 1, retained). Its holdAt-th Subscribe to a STATE topic waits
// for release, after closing entered.
type retainingTransport struct {
	*mockTransport
	rmu       sync.Mutex
	retained  map[string][]byte
	stateSubs int
	holdAt    int
	entered   chan struct{}
	release   chan struct{}
}

func newRetainingTransport(holdAt int) *retainingTransport {
	return &retainingTransport{
		mockTransport: newMockTransport(),
		retained:      map[string][]byte{},
		holdAt:        holdAt,
		entered:       make(chan struct{}),
		release:       make(chan struct{}),
	}
}

// publishRetained is a retained publish to t: the broker keeps it and
// delivers it to the subscriptions there are now.
func (r *retainingTransport) publishRetained(t string, data []byte) {
	r.rmu.Lock()
	r.retained[t] = data
	r.rmu.Unlock()
	r.deliver(t, data)
}

func (r *retainingTransport) Subscribe(ctx context.Context, t string, qos byte, h mqtt.MessageHandler) error {
	if strings.HasPrefix(t, "spBv1.0/STATE/") {
		r.rmu.Lock()
		r.stateSubs++
		hold := r.stateSubs == r.holdAt
		r.rmu.Unlock()
		if hold {
			close(r.entered)
			<-r.release
		}
	}
	if err := r.mockTransport.Subscribe(ctx, t, qos, h); err != nil {
		return err
	}
	r.rmu.Lock()
	data, ok := r.retained[t]
	r.rmu.Unlock()
	if ok {
		h(t, data)
	}
	return nil
}

// TestRetainedStateBeforeTheWalkSubscribes: the primary host comes back
// online while the walk's connection waits for it but has not subscribed
// to its STATE yet. The STATE reaches only the connection before, which
// ignores it; the broker retains it and delivers it on the walk's
// subscription, and the node goes online.
func TestRetainedStateBeforeTheWalkSubscribes(t *testing.T) {
	tr := newRetainingTransport(2) // the walk's STATE Subscribe is held
	cfg := testConfig()
	cfg.PrimaryHostID = "myHost"
	n, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	defer n.Close(ctx)
	stateTopic := topic.ForState("myHost")
	state := func(online bool, ts int64) []byte {
		b, _ := json.Marshal(statePayload{Online: online, Timestamp: ts})
		return b
	}

	tr.publishRetained(stateTopic, state(true, 1))
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if n.State() != Online {
		t.Fatalf("state = %s, want online: the retained STATE comes with the subscription", n.State())
	}
	m, _ := payload.NewMetric("x", pb.DataType_Int32, int32(0))
	if err := n.PublishBirth(ctx, []*pb.Payload_Metric{m}); err != nil {
		t.Fatal(err)
	}

	tr.publishRetained(stateTopic, state(false, 2))
	<-tr.entered // the walk waits for the host, its STATE not subscribed yet
	if n.State() != WaitingForPrimaryHost {
		t.Fatalf("state = %s, want waiting for the primary host", n.State())
	}
	tr.publishRetained(stateTopic, state(true, 3))
	if n.State() != WaitingForPrimaryHost {
		t.Fatalf("state = %s: the connection before took the STATE", n.State())
	}
	close(tr.release)
	eventually(t, "the end of the walk", func() bool { return walkDone(n) })
	if n.State() != Online {
		t.Fatalf("state = %s, want online: the retained STATE comes with the walk's subscription", n.State())
	}
	if err := n.PublishBirth(ctx, []*pb.Payload_Metric{m}); err != nil {
		t.Fatal(err)
	}
}

func TestConnectPassesCredentials(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, Config{GroupID: "g", EdgeNodeID: "n", BrokerURL: "tcp://b:1883", Username: "u", Password: "p"})
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)
	if err := n.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	if tr.connectOpts.Username != "u" || tr.connectOpts.Password != "p" {
		t.Errorf("credentials %q, %q", tr.connectOpts.Username, tr.connectOpts.Password)
	}
}

// Regression: a second metric with the same alias overwrote the first without
// a word, though Sparkplug requires aliases unique across the edge node.
func TestAliasUniqueness(t *testing.T) {
	ctx := context.Background()
	tr := newMockTransport()
	n, err := New(tr, Config{GroupID: "g", EdgeNodeID: "n", BrokerURL: "tcp://b:1883"})
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	metric := func(name string, alias uint64) *pb.Payload_Metric {
		return &pb.Payload_Metric{Name: strPtr(name), Alias: &alias, Datatype: dtPtr(pb.DataType_Double)}
	}

	if err := n.PublishBirth(ctx, []*pb.Payload_Metric{metric("a", 1), metric("b", 1)}); !errors.Is(err, ErrDuplicateID) {
		t.Fatalf("twice in NBIRTH: %v", err)
	}
	if n.born {
		t.Fatal("a refused NBIRTH left the node born")
	}
	if err := n.PublishBirth(ctx, []*pb.Payload_Metric{metric("a", 1)}); err != nil {
		t.Fatal(err)
	}
	if err := n.PublishDeviceBirth(ctx, "d1", []*pb.Payload_Metric{metric("x", 2), metric("y", 2)}); !errors.Is(err, ErrDuplicateID) {
		t.Fatalf("twice in DBIRTH: %v", err)
	}
	if err := n.PublishDeviceBirth(ctx, "d1", []*pb.Payload_Metric{metric("x", 1)}); !errors.Is(err, ErrDuplicateID) {
		t.Fatalf("alias of the node: %v", err)
	}
	if err := n.PublishDeviceBirth(ctx, "d1", []*pb.Payload_Metric{metric("x", 2)}); err != nil {
		t.Fatal(err)
	}
	if err := n.PublishDeviceBirth(ctx, "d2", []*pb.Payload_Metric{metric("x", 2)}); !errors.Is(err, ErrDuplicateID) {
		t.Fatalf("alias of another device: %v", err)
	}
	// A device repeats its birth, and a rebirth reuses every alias.
	if err := n.PublishDeviceBirth(ctx, "d1", []*pb.Payload_Metric{metric("x", 2)}); err != nil {
		t.Fatal(err)
	}
	if err := n.Rebirth(ctx); err != nil {
		t.Fatal(err)
	}
}

// deathHook runs a function when the NDEATH is about to be published.
type deathHook struct {
	*mockTransport
	before func()
}

func (d *deathHook) Publish(ctx context.Context, t string, qos byte, retained bool, p []byte) error {
	if strings.Contains(t, "/NDEATH/") {
		d.before()
	}
	return d.mockTransport.Publish(ctx, t, qos, retained, p)
}

// A rebirth requested while the node disconnected went out after its NDEATH:
// a host saw the node come back, and stayed with it online.
func TestNoBirthAfterNDEATH(t *testing.T) {
	tr := &deathHook{mockTransport: newMockTransport()}
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	m, _ := payload.NewMetric("x", pb.DataType_Int32, int32(0))
	if err := n.PublishBirth(ctx, []*pb.Payload_Metric{m}); err != nil {
		t.Fatal(err)
	}
	tr.before = func() {
		if err := n.Rebirth(ctx); !errors.Is(err, ErrNotConnected) {
			t.Errorf("rebirth during Disconnect: %v, want ErrNotConnected", err)
		}
	}

	if err := n.Disconnect(ctx); err != nil {
		t.Fatal(err)
	}

	msgs := tr.getPublished()
	if last := msgs[len(msgs)-1]; !strings.Contains(last.Topic, "/NDEATH/") {
		t.Errorf("last published %s, want the NDEATH", last.Topic)
	}
}

// A message that was on its way when the session ended does not go out.
func TestPublishAfterSessionEnded(t *testing.T) {
	tr := newMockTransport()
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if err := n.Disconnect(ctx); err != nil {
		t.Fatal(err)
	}
	if err := n.publish(ctx, topic.NDATA, "", payload.NewPayload(1)); !errors.Is(err, ErrNotConnected) {
		t.Errorf("publish: %v, want ErrNotConnected", err)
	}
}
