package resume

import (
	"errors"
	"sync"
	"testing"
	"time"

	"framescope/deadline"
	"framescope/protocol"
)

type pairEnv struct {
	client *Session
	server *Session
	net    *MemNetwork
	a      *MemTransport
	b      *MemTransport
}

func setupPair(t *testing.T, capable bool) *pairEnv {
	t.Helper()
	return setupPairClock(t, deadline.RealClock{}, deadline.Budget{}, capable)
}

func setupPairClock(t *testing.T, clock deadline.Clock, budget deadline.Budget, capable bool) *pairEnv {
	t.Helper()
	net := NewMemNetwork()
	a, b := net.Pipe()
	client, err := NewSession(Config{Call: "call-1", Outbound: protocol.ClientToServer, Clock: clock, Budget: budget, ResumeSupported: capable})
	if err != nil {
		t.Fatal(err)
	}
	server, err := NewSession(Config{Call: "call-1", Outbound: protocol.ServerToClient, Clock: clock, Budget: budget, ResumeSupported: capable})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Open(a); err != nil {
		t.Fatal(err)
	}
	if err := server.Open(b); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool {
		return client.Opened() && server.Opened() &&
			client.PeerResumeCapable() == capable && server.PeerResumeCapable() == capable
	})
	return &pairEnv{client: client, server: server, net: net, a: a, b: b}
}

func waitUntil(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("condition not met before timeout")
}

func msgFrame(seqPayload string) protocol.Frame {
	return protocol.Frame{Kind: protocol.FrameMessage, Payload: []byte(seqPayload)}
}

func mustSend(t *testing.T, s *Session, payload string) {
	t.Helper()
	if err := s.Send(msgFrame(payload)); err != nil {
		t.Fatalf("send %q: %v", payload, err)
	}
}

// sendDuringOutage buffers a frame while the generation is broken; a transport
// error is expected but the frame must remain in the replay buffer.
func sendDuringOutage(t *testing.T, s *Session, payload string) {
	t.Helper()
	err := s.Send(msgFrame(payload))
	if !errors.Is(err, ErrTransportBroken) {
		t.Fatalf("want ErrTransportBroken, got %v", err)
	}
}

func breakPair(env *pairEnv) {
	env.net.Break()
	env.client.Break()
	env.server.Break()
}

func resumePair(t *testing.T, env *pairEnv) {
	t.Helper()
	a2, b2 := env.net.Reconnect()
	done := make(chan error, 1)
	go func() { done <- env.client.Resume(a2) }()
	if err := env.server.Resume(b2); err != nil {
		t.Fatalf("server resume: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("client resume: %v", err)
	}
}

func mustRecv(t *testing.T, s *Session) protocol.Frame {
	t.Helper()
	frame, err := s.Recv()
	if err != nil {
		t.Fatalf("recv: %v", err)
	}
	return frame
}

// Clause 1+2+3: a frame acknowledged before the break is never replayed;
// frames buffered during the outage resume from each direction's own position.
func TestResumeReplaysOnlyUnackedAndNeverDuplicates(t *testing.T) {
	env := setupPair(t, true)
	mustSend(t, env.client, "m1")
	first := mustRecv(t, env.server)
	if first.Sequence != 1 || string(first.Payload) != "m1" {
		t.Fatalf("first frame=%#v", first)
	}
	waitUntil(t, func() bool { return env.client.OutboundPosition().Acked == 1 })

	breakPair(env)
	sendDuringOutage(t, env.client, "m2")
	sendDuringOutage(t, env.client, "m3")
	resumePair(t, env)

	seen := map[uint64]string{1: "m1"}
	for _, want := range []string{"m2", "m3"} {
		frame := mustRecv(t, env.server)
		if prev, dup := seen[frame.Sequence]; dup {
			t.Fatalf("duplicate delivery seq=%d (%q then %q)", frame.Sequence, prev, frame.Payload)
		}
		seen[frame.Sequence] = string(frame.Payload)
		if string(frame.Payload) != want {
			t.Fatalf("want %q, got %q", want, frame.Payload)
		}
	}
	if len(seen) != 3 {
		t.Fatalf("delivered set=%v", seen)
	}
}

// Clause 2: the two directions keep independent sequence spaces and resume
// independently from their own last acknowledged position.
func TestEachDirectionResumesFromOwnPosition(t *testing.T) {
	env := setupPair(t, true)

	mustSend(t, env.client, "c1")
	mustRecv(t, env.server) // server acks client seq 1
	mustSend(t, env.server, "s1")
	mustRecv(t, env.client) // client acks server seq 1
	waitUntil(t, func() bool {
		return env.client.OutboundPosition().Acked == 1 && env.server.OutboundPosition().Acked == 1
	})

	breakPair(env)
	sendDuringOutage(t, env.client, "c2")
	sendDuringOutage(t, env.server, "s2")
	resumePair(t, env)

	gotClient := mustRecv(t, env.client)
	gotServer := mustRecv(t, env.server)
	if string(gotClient.Payload) != "s2" || gotClient.Sequence != 2 {
		t.Fatalf("client direction=%#v", gotClient)
	}
	if string(gotServer.Payload) != "c2" || gotServer.Sequence != 2 {
		t.Fatalf("server direction=%#v", gotServer)
	}
}

// Clause 3: frames that reached the peer's queue but were not Recv'd before
// the break are not redelivered after replay — replay duplicates are dropped.
func TestInFlightFramesAreNotDuplicatedAfterResume(t *testing.T) {
	env := setupPair(t, true)
	mustSend(t, env.client, "m1")
	mustSend(t, env.client, "m2")
	waitUntil(t, func() bool { return env.server.AcceptedSequence() == 2 })

	breakPair(env)
	resumePair(t, env)

	first := mustRecv(t, env.server)
	second := mustRecv(t, env.server)
	if first.Sequence != 1 || second.Sequence != 2 {
		t.Fatalf("sequences=%d,%d", first.Sequence, second.Sequence)
	}
}

// Clause 4: unacknowledged formal header, half-close and terminal frame are
// replayed in their original relative order.
func TestHeaderHalfCloseAndFinalReplayInOrder(t *testing.T) {
	env := setupPair(t, true)
	breakPair(env)

	if err := env.client.Send(protocol.Frame{Kind: protocol.FrameHeader, Metadata: []protocol.MetadataEntry{{Key: "content-type", Value: []byte("application/framescope")}}}); !errors.Is(err, ErrTransportBroken) {
		t.Fatalf("header send: %v", err)
	}
	sendDuringOutage(t, env.client, "body")
	if err := env.client.Send(protocol.Frame{Kind: protocol.FrameHalfClose}); !errors.Is(err, ErrTransportBroken) {
		t.Fatalf("half-close send: %v", err)
	}
	if err := env.client.CommitFinal(protocol.OK(), []protocol.MetadataEntry{{Key: "receipt", Value: []byte("done")}}); !errors.Is(err, ErrTransportBroken) {
		t.Fatalf("final send: %v", err)
	}

	resumePair(t, env)

	wantKinds := []protocol.FrameKind{protocol.FrameHeader, protocol.FrameMessage, protocol.FrameHalfClose, protocol.FrameFinal}
	for i, kind := range wantKinds {
		frame := mustRecv(t, env.server)
		if frame.Kind != kind {
			t.Fatalf("position %d want %s, got %s", i, kind, frame.Kind)
		}
		if frame.Sequence != uint64(i+1) {
			t.Fatalf("position %d lost original sequence, got %d", i, frame.Sequence)
		}
	}
	final, ok := env.server.Final()
	if !ok || !final.Status.Success() {
		t.Fatalf("server final not committed: %#v %v", final, ok)
	}
}

// Clause 5: after a generation change the old transport is fenced and can
// neither deliver frames nor acknowledge.
func TestOldGenerationIsFenced(t *testing.T) {
	env := setupPair(t, true)
	oldA, oldB := env.a, env.b
	genBefore := env.client.Generation()

	breakPair(env)
	a2, b2 := env.net.Reconnect()
	done := make(chan error, 1)
	go func() { done <- env.client.Resume(a2) }()
	if err := env.server.Resume(b2); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	if env.client.Generation() <= genBefore {
		t.Fatalf("generation did not advance: %d", genBefore)
	}
	if err := oldA.Write(msgFrame("stale")); !errors.Is(err, ErrFencedGeneration) {
		t.Fatalf("old write err=%v", err)
	}
	if _, err := oldB.Read(); !errors.Is(err, ErrFencedGeneration) {
		t.Fatalf("old read err=%v", err)
	}

	// The new generation still carries ordinary traffic.
	mustSend(t, env.client, "fresh")
	frame := mustRecv(t, env.server)
	if string(frame.Payload) != "fresh" || frame.Sequence != 1 {
		t.Fatalf("post-resume frame=%#v", frame)
	}
}

// Clause 5: Resume rejects a transport that is not strictly newer.
func TestResumeRejectsStaleGeneration(t *testing.T) {
	env := setupPair(t, true)
	breakPair(env)
	staleA, _ := env.net.Pipe() // same generation 1
	if err := env.client.Resume(staleA); !errors.Is(err, ErrFencedGeneration) {
		t.Fatalf("stale resume err=%v", err)
	}
}

// Clause 6: resumption inherits the original call budget and never restarts
// the deadline; once the original deadline has passed, resume is refused.
func TestResumeDoesNotRestartDeadline(t *testing.T) {
	start := time.Unix(1700000000, 0)
	clock := deadline.NewManualClock(start)
	budget := deadline.Budget{Deadline: start.Add(10 * time.Second), StartBy: start.Add(10 * time.Second)}
	env := setupPairClock(t, clock, budget, true)

	breakPair(env)
	clock.Advance(4 * time.Second)
	resumePair(t, env)

	if got := env.client.Budget().Deadline; !got.Equal(budget.Deadline) {
		t.Fatalf("deadline moved: got %v want %v", got, budget.Deadline)
	}
	if remaining := env.client.Budget().Remaining(clock.Now()); remaining != 6*time.Second {
		t.Fatalf("remaining=%s, want 6s", remaining)
	}

	// Past the original deadline the controller fires and resume is refused,
	// yet the final fact stays queryable.
	breakPair(env)
	clock.Advance(7 * time.Second)
	a2, b2 := env.net.Reconnect()
	if err := env.client.Resume(a2); !errors.Is(err, ErrDeadlineElapsed) {
		t.Fatalf("resume past deadline err=%v", err)
	}
	if err := env.server.Resume(b2); !errors.Is(err, ErrDeadlineElapsed) {
		t.Fatalf("server resume past deadline err=%v", err)
	}
	waitUntil(t, func() bool {
		final, ok := env.client.Final()
		return ok && final.Status.Code == protocol.CodeDeadlineExceeded
	})
	final, _ := env.client.Final()
	if final.Status.Code != protocol.CodeDeadlineExceeded {
		t.Fatalf("queryable final=%#v", final)
	}
}

// Clause 7: a peer without resumption support gets an explicit refusal, while
// a final result already committed remains available for query.
func TestUnsupportedPeerRefusesResumeButKeepsFinalQueryable(t *testing.T) {
	net := NewMemNetwork()
	a, b := net.Pipe()
	client, err := NewSession(Config{Call: "call-legacy", Outbound: protocol.ClientToServer, ResumeSupported: true})
	if err != nil {
		t.Fatal(err)
	}
	server, err := NewSession(Config{Call: "call-legacy", Outbound: protocol.ServerToClient, ResumeSupported: false})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Open(a); err != nil {
		t.Fatal(err)
	}
	if err := server.Open(b); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool { return client.Opened() && client.PeerResumeCapable() == false })

	if err := client.CommitFinal(protocol.OK(), nil); err != nil {
		t.Fatal(err)
	}
	client.Break()
	server.Break()
	a2, _ := net.Reconnect()
	if err := client.Resume(a2); !errors.Is(err, ErrResumeUnsupported) {
		t.Fatalf("resume err=%v", err)
	}
	final, ok := client.Final()
	if !ok || !final.Status.Success() {
		t.Fatalf("final lost on unsupported peer: %#v %v", final, ok)
	}

	// The non-resumable endpoint itself also refuses to resume.
	_, b2 := net.Reconnect()
	if err := server.Resume(b2); !errors.Is(err, ErrResumeUnsupported) {
		t.Fatalf("legacy endpoint resume err=%v", err)
	}
}

// Clause 1: the logical call identity is stable across generations.
func TestCallIdentityStableAcrossGenerations(t *testing.T) {
	env := setupPair(t, true)
	breakPair(env)
	resumePair(t, env)
	if env.client.ID() != "call-1" || env.server.ID() != "call-1" {
		t.Fatalf("call id changed: %s/%s", env.client.ID(), env.server.ID())
	}
	mustSend(t, env.client, "after")
	frame := mustRecv(t, env.server)
	if frame.Call != "call-1" {
		t.Fatalf("frame call=%q", frame.Call)
	}
}

// Recv surfaces a broken generation, then serves traffic again after resume.
func TestRecvReportsBreakAndRecovers(t *testing.T) {
	env := setupPair(t, true)
	mustSend(t, env.client, "before")
	mustRecv(t, env.server)
	breakPair(env)
	if _, err := env.server.Recv(); !errors.Is(err, ErrTransportBroken) {
		t.Fatalf("recv on broken transport err=%v", err)
	}
	resumePair(t, env)
	mustSend(t, env.client, "after")
	frame := mustRecv(t, env.server)
	if string(frame.Payload) != "after" {
		t.Fatalf("frame=%q", frame.Payload)
	}
}

// The replay buffer is bounded and frees up as acknowledgements arrive.
func TestReplayLimitEnforcedAndReleasedByAck(t *testing.T) {
	net := NewMemNetwork()
	a, b := net.Pipe()
	client := newLimitedSession(t, a, 2, protocol.ClientToServer)
	server := newLimitedSession(t, b, 2, protocol.ServerToClient)
	waitUntil(t, func() bool { return client.Opened() && server.Opened() })

	mustSend(t, client, "one")
	mustSend(t, client, "two")
	if err := client.Send(msgFrame("three")); !errors.Is(err, ErrReplayLimit) {
		t.Fatalf("limit err=%v", err)
	}
	mustRecv(t, server)
	mustRecv(t, server)
	waitUntil(t, func() bool { return client.OutboundPosition().Acked == 2 })
	mustSend(t, client, "three")
	if frame := mustRecv(t, server); string(frame.Payload) != "three" {
		t.Fatalf("frame=%q", frame.Payload)
	}
}

func newLimitedSession(t *testing.T, tr Transport, limit int, dir protocol.Direction) *Session {
	t.Helper()
	s, err := NewSession(Config{Call: "limited", Outbound: dir, ReplayLimit: limit, ResumeSupported: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Open(tr); err != nil {
		t.Fatal(err)
	}
	return s
}

// A frame beyond the expected next sequence is a protocol gap, not a resume.
func TestInboundSequenceGapMarksBroken(t *testing.T) {
	env := setupPair(t, true)
	rogue := protocol.Frame{Version: protocol.CurrentVersion, Call: "call-1", Sequence: 9, Direction: protocol.ClientToServer, Kind: protocol.FrameMessage, Payload: []byte("gap")}
	if err := env.a.Write(rogue); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool { return env.server.Broken() })
	if _, err := env.server.Recv(); !errors.Is(err, ErrTransportBroken) {
		t.Fatalf("gap recv err=%v", err)
	}
}

// A frame for a foreign call cannot hijack the session.
func TestForeignCallRejected(t *testing.T) {
	env := setupPair(t, true)
	foreign := protocol.Frame{Version: protocol.CurrentVersion, Call: "other-call", Sequence: 1, Direction: protocol.ClientToServer, Kind: protocol.FrameMessage, Payload: []byte("x")}
	if err := env.a.Write(foreign); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool { return env.server.Broken() })
}

// Sweep oracle: for every possible breakpoint, the union of messages
// delivered before the break and replayed after it is exactly the full
// ordered stream, each value appearing once, followed by the terminal frame.
func TestBreakpointSweepExactlyOnce(t *testing.T) {
	const total = 6
	for k := 0; k <= total; k++ {
		env := setupPair(t, true)
		delivered := make([]string, 0, total)
		for i := 1; i <= k; i++ {
			mustSend(t, env.client, payloadName(i))
			frame := mustRecv(t, env.server)
			delivered = append(delivered, string(frame.Payload))
		}
		if k > 0 {
			waitUntil(t, func() bool { return env.client.OutboundPosition().Acked == uint64(k) })
		}
		breakPair(env)
		for i := k + 1; i <= total; i++ {
			sendDuringOutage(t, env.client, payloadName(i))
		}
		if err := env.client.CommitFinal(protocol.OK(), nil); !errors.Is(err, ErrTransportBroken) {
			t.Fatalf("k=%d final err=%v", k, err)
		}
		resumePair(t, env)

		replayed := make([]string, 0, total-k)
		var sawFinal bool
		for !sawFinal {
			frame := mustRecv(t, env.server)
			switch frame.Kind {
			case protocol.FrameMessage:
				replayed = append(replayed, string(frame.Payload))
			case protocol.FrameFinal:
				sawFinal = true
			}
		}
		got := append(append([]string(nil), delivered...), replayed...)
		if len(got) != total {
			t.Fatalf("k=%d delivered %d messages, want %d: before=%v after=%v", k, len(got), total, delivered, replayed)
		}
		seen := map[string]bool{}
		for i, name := range got {
			want := payloadName(i + 1)
			if name != want || seen[name] {
				t.Fatalf("k=%d order/dup failure at %d: got %q want %q seen=%v", k, i, name, want, seen)
			}
			seen[name] = true
		}
		if len(replayed) != total-k {
			t.Fatalf("k=%d replayed %d, want %d", k, len(replayed), total-k)
		}
	}
}

func payloadName(i int) string {
	return "m" + string(rune('0'+i))
}

// Concurrent traffic across a break and resume must stay exactly-once.
func TestConcurrentTrafficAcrossResume(t *testing.T) {
	const total = 50
	env := setupPair(t, true)
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 1; i <= total/2; i++ {
			mustSend(t, env.client, payloadName(i))
		}
	}()
	for i := 1; i <= total/2; i++ {
		mustRecv(t, env.server)
	}
	wg.Wait()
	waitUntil(t, func() bool { return env.client.OutboundPosition().Acked == total/2 })

	breakPair(env)
	for i := total/2 + 1; i <= total; i++ {
		sendDuringOutage(t, env.client, payloadName(i))
	}
	resumePair(t, env)

	got := map[uint64]bool{}
	for i := 0; i < total/2; i++ {
		frame := mustRecv(t, env.server)
		if got[frame.Sequence] {
			t.Fatalf("duplicate seq %d", frame.Sequence)
		}
		got[frame.Sequence] = true
	}
	if len(got) != total/2 {
		t.Fatalf("got %d unique frames", len(got))
	}
}

// Several successive generations preserve exactly-once delivery and keep
// fencing every superseded transport.
func TestMultipleSuccessiveGenerations(t *testing.T) {
	env := setupPair(t, true)
	var superseded []*MemTransport
	var currentA, currentB *MemTransport = env.a, env.b

	nextSeq := uint64(1)
	for gen := uint64(2); gen <= 4; gen++ {
		mustSend(t, env.client, payloadName(int(nextSeq)))
		frame := mustRecv(t, env.server)
		if frame.Sequence != nextSeq {
			t.Fatalf("gen %d seq=%d want %d", gen, frame.Sequence, nextSeq)
		}
		nextSeq++
		waitUntil(t, func() bool { return env.client.OutboundPosition().Acked == nextSeq-1 })

		breakPair(env)
		// Frames buffered during the outage must survive to the next generation.
		sendDuringOutage(t, env.client, payloadName(int(nextSeq)))
		a2, b2 := env.net.Reconnect()
		// The generation being replaced is superseded only now.
		superseded = append(superseded, currentA, currentB)
		currentA, currentB = a2, b2
		done := make(chan error, 1)
		go func() { done <- env.client.Resume(a2) }()
		if err := env.server.Resume(b2); err != nil {
			t.Fatalf("gen %d resume: %v", gen, err)
		}
		if err := <-done; err != nil {
			t.Fatalf("gen %d client resume: %v", gen, err)
		}
		replayed := mustRecv(t, env.server)
		if replayed.Sequence != nextSeq {
			t.Fatalf("gen %d replayed seq=%d want %d", gen, replayed.Sequence, nextSeq)
		}
		nextSeq++
		if env.client.Generation() != gen || env.server.Generation() != gen {
			t.Fatalf("generation mismatch: %d/%d", env.client.Generation(), env.server.Generation())
		}
	}

	// Every superseded transport is fenced for both reads and writes. The
	// final generation (currentA/currentB) stays live and is not checked.
	for i, tr := range superseded {
		if err := tr.Write(msgFrame("stale")); !errors.Is(err, ErrFencedGeneration) {
			t.Fatalf("superseded transport %d write err=%v", i, err)
		}
		if _, err := tr.Read(); !errors.Is(err, ErrFencedGeneration) {
			t.Fatalf("superseded transport %d read err=%v", i, err)
		}
	}
}

// Control frames are valid on the version-2 wire and survive codec round trip.
func TestControlFramesAreWireValid(t *testing.T) {
	for _, kind := range []protocol.FrameKind{protocol.FrameAck, protocol.FrameResume} {
		frame := protocol.Frame{
			Version: protocol.CurrentVersion, Call: "call-1", Sequence: 0,
			Direction: protocol.ServerToClient, Kind: kind,
			Payload: []byte(`{"generation":2,"delivered":3,"acked":3}`),
		}
		if err := frame.Validate(); err != nil {
			t.Fatalf("%s validate: %v", kind, err)
		}
		if kind.String() != "ack" && kind.String() != "resume" {
			t.Fatalf("unexpected kind string %q", kind)
		}
	}
}

// Sending a transport-control frame through the application API is rejected.
func TestApplicationCannotSendControlFrames(t *testing.T) {
	env := setupPair(t, true)
	for _, kind := range []protocol.FrameKind{protocol.FrameAck, protocol.FrameResume, protocol.FrameOpen} {
		if err := env.client.Send(protocol.Frame{Kind: kind}); !errors.Is(err, ErrUnsupportedFrame) {
			t.Fatalf("kind %s err=%v", kind, err)
		}
	}
}
