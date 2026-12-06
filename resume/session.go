package resume

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"framescope/completion"
	"framescope/deadline"
	"framescope/metadata"
	"framescope/protocol"
)

// CapabilityMetadataKey advertises resumption support inside an Open frame.
// The key obeys protocol metadata naming rules and is not reserved.
const CapabilityMetadataKey = "resume-capable"

// DefaultReplayLimit bounds the unacknowledged replay buffer per direction.
const DefaultReplayLimit = 4096

var (
	// ErrNotOpened is returned when a call action precedes the Open handshake.
	ErrNotOpened = errors.New("resume: session not opened")
	// ErrAlreadyOpened is returned when Open is attempted twice.
	ErrAlreadyOpened = errors.New("resume: session already opened")
	// ErrFinal is returned when a send is attempted after the final fact.
	ErrFinal = errors.New("resume: call already final")
	// ErrUnsupportedFrame rejects frames applications must not send directly.
	ErrUnsupportedFrame = errors.New("resume: control frame cannot be sent by application")
	// ErrReplayLimit means the unacknowledged buffer is full; progress resumes
	// once the peer acknowledges delivery on a live generation.
	ErrReplayLimit = errors.New("resume: replay buffer limit reached")
	// ErrResumeUnsupported means the peer never advertised resumption.
	ErrResumeUnsupported = errors.New("resume: peer does not support resumption")
	// ErrDeadlineElapsed means the original call deadline is already past; the
	// call is final and the final result remains queryable.
	ErrDeadlineElapsed = errors.New("resume: call deadline elapsed before resume")
	// ErrInvalidPosition means the peer asked to resume ahead of what was sent.
	ErrInvalidPosition = errors.New("resume: invalid resume position")
	// ErrSequenceGap means a frame arrived beyond the expected next sequence.
	ErrSequenceGap = errors.New("resume: inbound sequence gap")
	// ErrCallMismatch means a frame for another call arrived on the transport.
	ErrCallMismatch = errors.New("resume: frame call id mismatch")
	// ErrCallComplete is returned by Recv after the final frame when the call
	// succeeded, mirroring a clean remote end-of-stream.
	ErrCallComplete = errors.New("resume: call completed")
)

// Position is a cumulative delivery point in one direction. Delivered is the
// highest sequence handed to the application; Acked is the highest delivery
// confirmed back to the sender and therefore releasable from replay storage.
type Position struct {
	Delivered uint64
	Acked     uint64
}

// Config configures a resumable logical call.
type Config struct {
	Call            protocol.CallID
	Outbound        protocol.Direction
	Clock           deadline.Clock
	Budget          deadline.Budget
	ReplayLimit     int
	ResumeSupported bool
}

// controlBody is the JSON payload shared by Ack and Resume control frames.
// Both watermarks refer to the sender's inbound direction, i.e. they confirm
// frames the receiver of this control frame originally sent.
type controlBody struct {
	Generation uint64 `json:"generation"`
	Delivered  uint64 `json:"delivered"`
	Acked      uint64 `json:"acked,omitempty"`
}

// Session is one endpoint of a logical call whose transport can be replaced.
// All state that must survive a disconnect lives here rather than on a
// transport: per-direction sequences, delivery/acknowledgement watermarks and
// the ordered replay buffer.
type Session struct {
	mu sync.Mutex

	call     protocol.CallID
	outbound protocol.Direction
	clock    deadline.Clock
	budget   deadline.Budget
	limit    int
	capable  bool
	peerCap  bool

	transport  Transport
	gen        uint64
	opened     bool
	broken     bool
	openDone   chan struct{}
	resumeDone chan struct{}

	// nextSeq is the next outbound data sequence; replay holds every outbound
	// data frame whose sequence is still greater than ackedSeq.
	nextSeq  uint64
	ackedSeq uint64
	// peerDelivered is the highest outbound sequence the peer has handed to
	// its application, learned from resume handshakes and acknowledgements.
	peerDelivered uint64
	replay        []protocol.Frame

	// recvSeq is the highest inbound data sequence accepted (dedup frontier);
	// the next expected sequence is recvSeq+1. deliveredSeq is the highest
	// actually returned from Recv.
	queue        []protocol.Frame
	recvSeq      uint64
	deliveredSeq uint64
	recvWake     chan struct{}

	arbiter    *completion.Arbiter
	controller *deadline.Controller
}

// NewSession creates a resumable endpoint. No transport work happens until
// Open binds the first connection generation.
func NewSession(config Config) (*Session, error) {
	if config.Call == "" {
		return nil, protocol.ErrInvalidCallID
	}
	if config.Outbound != protocol.ClientToServer && config.Outbound != protocol.ServerToClient {
		return nil, fmt.Errorf("%w: direction", protocol.ErrInvalidFrame)
	}
	if config.Clock == nil {
		config.Clock = deadline.RealClock{}
	}
	if config.ReplayLimit <= 0 {
		config.ReplayLimit = DefaultReplayLimit
	}
	s := &Session{
		call:       config.Call,
		outbound:   config.Outbound,
		clock:      config.Clock,
		budget:     config.Budget,
		limit:      config.ReplayLimit,
		capable:    config.ResumeSupported,
		openDone:   make(chan struct{}),
		resumeDone: make(chan struct{}),
		recvWake:   make(chan struct{}, 1),
		arbiter:    completion.NewArbiter(),
	}
	if config.Budget.HasDeadline() {
		s.controller = deadline.NewController(config.Clock, config.Budget, func(time.Time) {
			s.commit(protocol.ErrorStatus(protocol.CodeDeadlineExceeded, "deadline exceeded"),
				metadata.Empty(), completion.CauseDeadline)
		})
	}
	return s, nil
}

// ID reports the stable logical call identifier, unchanged across generations.
func (s *Session) ID() protocol.CallID { return s.call }

// Generation reports the bound connection generation, zero before Open.
func (s *Session) Generation() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gen
}

// Budget returns the original call budget. Reconnection never restarts it.
func (s *Session) Budget() deadline.Budget { return s.budget }

// ResumeCapable reports whether this endpoint offers resumption.
func (s *Session) ResumeCapable() bool { return s.capable }

// PeerResumeCapable reports the capability learned from the peer's Open frame.
func (s *Session) PeerResumeCapable() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.peerCap
}

// Broken reports whether the current generation is severed.
func (s *Session) Broken() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.broken
}

// Opened reports whether the Open handshake has completed.
func (s *Session) Opened() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.opened
}

// AcceptedSequence reports the highest inbound data sequence accepted. It is
// the dedup frontier and safe to read while the pump is running.
func (s *Session) AcceptedSequence() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.recvSeq
}

// OutboundPosition returns the delivery/ack watermarks for frames this
// endpoint has sent.
func (s *Session) OutboundPosition() Position {
	s.mu.Lock()
	defer s.mu.Unlock()
	return Position{Delivered: s.peerDelivered, Acked: s.ackedSeq}
}

// InboundPosition returns the delivery/ack watermarks for inbound frames.
func (s *Session) InboundPosition() Position {
	s.mu.Lock()
	defer s.mu.Unlock()
	return Position{Delivered: s.deliveredSeq, Acked: s.deliveredSeq}
}

// Open binds the first transport generation and exchanges capability
// advertisements. The logical call is established once and never re-created.
func (s *Session) Open(t Transport) error {
	s.mu.Lock()
	if s.opened {
		s.mu.Unlock()
		return ErrAlreadyOpened
	}
	s.transport = t
	s.gen = t.Generation()
	s.broken = false
	s.mu.Unlock()

	open := protocol.Frame{
		Version:   protocol.CurrentVersion,
		Call:      s.call,
		Sequence:  0,
		Direction: s.outbound,
		Kind:      protocol.FrameOpen,
	}
	if s.capable {
		open.Metadata = []protocol.MetadataEntry{{Key: CapabilityMetadataKey, Value: []byte("true")}}
	}
	if err := t.Write(open); err != nil {
		s.markBroken()
		return err
	}
	go s.pump(t)
	return nil
}

// pump is the per-generation read loop. It exits on the first transport
// failure; a replacement generation starts a fresh pump.
func (s *Session) pump(t Transport) {
	for {
		frame, err := t.Read()
		if err != nil {
			s.handleReadError(t, err)
			return
		}
		if stop := s.dispatch(t, frame); stop {
			return
		}
	}
}

// handleReadError fences stale generations silently; a break of the current
// generation merely marks the session broken so the application can resume.
func (s *Session) handleReadError(t Transport, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if t.Generation() != s.gen || s.transport != t {
		return
	}
	if !s.broken {
		s.broken = true
		s.signalRecvLocked()
		s.failHandshakeLocked(s.openDone)
		s.failHandshakeLocked(s.resumeDone)
	}
}

// dispatch classifies one inbound frame. It returns true when the pump must
// stop, i.e. it ran on a fenced generation or saw a foreign call.
func (s *Session) dispatch(t Transport, frame protocol.Frame) bool {
	s.mu.Lock()
	if t.Generation() != s.gen || s.transport != t {
		s.mu.Unlock()
		return true
	}
	if frame.Call != s.call {
		s.mu.Unlock()
		s.markBroken()
		return true
	}
	switch frame.Kind {
	case protocol.FrameOpen:
		s.peerCap = hasCapability(frame.Metadata)
		s.opened = true
		s.broken = false
		ch := s.openDone
		s.mu.Unlock()
		closeHandshake(ch)
		s.signalRecv()
		return false
	case protocol.FrameResume:
		return s.handleResume(frame)
	case protocol.FrameAck:
		return s.handleAck(frame)
	default:
		return s.handleDataFrame(frame)
	}
}

// handleResume adopts the peer's confirmed position, releases replay storage
// and answers with this endpoint's own position, in that order.
func (s *Session) handleResume(frame protocol.Frame) bool {
	var body controlBody
	if err := json.Unmarshal(frame.Payload, &body); err != nil || body.Generation != s.gen {
		s.mu.Unlock()
		return false
	}
	watermark := body.Delivered
	if body.Acked > watermark {
		watermark = body.Acked
	}
	if watermark > s.nextSeq {
		s.mu.Unlock()
		s.markBroken()
		return true
	}
	if watermark > s.peerDelivered {
		s.peerDelivered = watermark
	}
	s.trimReplayLocked(watermark)
	ch := s.resumeDone
	t := s.transport
	s.mu.Unlock()

	closeHandshake(ch)
	go s.sendPosition(t, protocol.FrameResume)
	return false
}

// handleAck advances the cumulative acknowledgement watermark and releases
// every frame the peer has confirmed delivered.
func (s *Session) handleAck(frame protocol.Frame) bool {
	var body controlBody
	if err := json.Unmarshal(frame.Payload, &body); err != nil || body.Generation != s.gen {
		s.mu.Unlock()
		return false
	}
	watermark := body.Acked
	if body.Delivered > watermark {
		watermark = body.Delivered
	}
	if watermark > s.nextSeq {
		s.mu.Unlock()
		s.markBroken()
		return true
	}
	if watermark > s.peerDelivered {
		s.peerDelivered = watermark
	}
	s.trimReplayLocked(watermark)
	s.mu.Unlock()
	return false
}

// handleDataFrame enforces the per-direction sequence, drops duplicates and
// enqueues in-order frames. Delivery acknowledgement is emitted by Recv once
// the frame is actually handed to the application.
func (s *Session) handleDataFrame(frame protocol.Frame) bool {
	if frame.Sequence <= s.recvSeq {
		// Already accepted (and possibly delivered) before the disconnect;
		// replay duplicates are never redelivered.
		s.mu.Unlock()
		return false
	}
	if frame.Sequence != s.recvSeq+1 {
		s.mu.Unlock()
		s.markBroken()
		return true
	}
	s.recvSeq = frame.Sequence
	s.queue = append(s.queue, frame)
	isFinal := frame.Kind == protocol.FrameFinal
	s.mu.Unlock()

	s.signalRecv()
	if isFinal {
		trailer := metadata.Empty()
		if len(frame.Metadata) > 0 {
			trailer, _ = metadata.FromEntries(frame.Metadata)
		}
		s.commit(frame.Status, trailer, completion.CauseRemote)
	}
	return false
}

// Recv returns the next in-order inbound frame, blocking while the current
// generation is healthy. Frames queued before a break are delivered first,
// and a duplicate replay of an already delivered frame never reaches here.
func (s *Session) Recv() (protocol.Frame, error) {
	for {
		s.mu.Lock()
		if len(s.queue) > 0 {
			frame := s.queue[0]
			s.queue = s.queue[1:]
			s.deliveredSeq = frame.Sequence
			t := s.transport
			gen := s.gen
			s.mu.Unlock()
			go s.sendAck(t, gen, frame.Sequence)
			return frame, nil
		}
		if final, ok := s.arbiter.Snapshot(); ok {
			s.mu.Unlock()
			return protocol.Frame{}, finalError(final)
		}
		if s.broken {
			s.mu.Unlock()
			return protocol.Frame{}, ErrTransportBroken
		}
		if !s.opened {
			open := s.openDone
			s.mu.Unlock()
			<-open
			continue
		}
		wake := s.recvWake
		s.mu.Unlock()
		<-wake
	}
}

// Send appends a data frame to the outbound direction. The frame is durably
// buffered for replay before the transport write, so a write failure after a
// break is recoverable through Resume rather than losing the frame.
func (s *Session) Send(frame protocol.Frame) error {
	if !isDataKind(frame.Kind) {
		return ErrUnsupportedFrame
	}
	s.mu.Lock()
	if !s.opened {
		s.mu.Unlock()
		return ErrNotOpened
	}
	if _, final := s.arbiter.Snapshot(); final {
		s.mu.Unlock()
		return ErrFinal
	}
	if len(s.replay) >= s.limit {
		s.mu.Unlock()
		return ErrReplayLimit
	}
	s.nextSeq++
	frame.Version = protocol.CurrentVersion
	frame.Call = s.call
	frame.Sequence = s.nextSeq
	frame.Direction = s.outbound
	if err := frame.Validate(); err != nil {
		s.nextSeq--
		s.mu.Unlock()
		return err
	}
	s.replay = append(s.replay, frame)
	t := s.transport
	broken := s.broken
	s.mu.Unlock()

	if broken {
		return ErrTransportBroken
	}
	if err := t.Write(frame); err != nil {
		s.markBroken()
		return err
	}
	return nil
}

// Resume replaces the transport and continues the same logical call. Every
// unacknowledged outbound frame — formal headers, half-close and the terminal
// frame included — is replayed in its original order with its original
// sequence so the peer can suppress anything already delivered.
func (s *Session) Resume(t Transport) error {
	s.mu.Lock()
	if !s.opened {
		s.mu.Unlock()
		return ErrNotOpened
	}
	if !s.capable || !s.peerCap {
		s.mu.Unlock()
		return ErrResumeUnsupported
	}
	if s.budget.Expired(s.clock.Now()) {
		s.mu.Unlock()
		return ErrDeadlineElapsed
	}
	if t.Generation() <= s.gen {
		s.mu.Unlock()
		return fmt.Errorf("%w: generation %d not newer than %d", ErrFencedGeneration, t.Generation(), s.gen)
	}
	s.transport = t
	s.gen = t.Generation()
	s.broken = false
	s.resumeDone = make(chan struct{})
	done := s.resumeDone
	pending := append([]protocol.Frame(nil), s.replay...)
	delivered := s.deliveredSeq
	s.mu.Unlock()

	go s.pump(t)

	body, _ := json.Marshal(controlBody{Generation: t.Generation(), Delivered: delivered, Acked: delivered})
	resume := protocol.Frame{
		Version: protocol.CurrentVersion, Call: s.call, Sequence: 0,
		Direction: s.outbound, Kind: protocol.FrameResume, Payload: body,
	}
	if err := t.Write(resume); err != nil {
		s.markBroken()
		return err
	}
	if err := s.flushPending(t, pending); err != nil {
		s.markBroken()
		return err
	}
	<-done
	return nil
}

// flushPending writes replayed frames in original sequence order.
func (s *Session) flushPending(t Transport, pending []protocol.Frame) error {
	for _, frame := range pending {
		if err := t.Write(frame); err != nil {
			return err
		}
	}
	return nil
}

// Break marks the current generation severed without releasing call state.
// It is an explicit alternative to waiting for the transport read to fail.
func (s *Session) Break() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.broken {
		s.broken = true
		s.signalRecvLocked()
		s.failHandshakeLocked(s.openDone)
		s.failHandshakeLocked(s.resumeDone)
	}
}

// Final returns the committed final fact once one exists.
func (s *Session) Final() (completion.Final, bool) { return s.arbiter.Snapshot() }

// Wait blocks until the call reaches a final fact.
func (s *Session) Wait() completion.Final { return s.arbiter.Wait() }

// CommitFinal publishes a terminal frame and its status atomically. When the
// transport is already broken the frame is still buffered for replay and the
// local final fact remains queryable.
func (s *Session) CommitFinal(status protocol.Status, trailer []protocol.MetadataEntry) error {
	if status.IsZero() {
		return completion.ErrInvalidFinal
	}
	frame := protocol.Frame{
		Version: protocol.CurrentVersion, Call: s.call, Direction: s.outbound,
		Kind: protocol.FrameFinal, Status: status, Metadata: trailer,
	}
	err := s.Send(frame)
	if err != nil && !isTransportError(err) {
		return err
	}
	bag := metadata.Empty()
	if len(trailer) > 0 {
		bag, _ = metadata.FromEntries(trailer)
	}
	s.commit(status, bag, completion.CauseRemote)
	return err
}

// commit funnels every terminal cause through the arbiter, so the first final
// fact wins and stays queryable regardless of later transport events.
func (s *Session) commit(status protocol.Status, trailer metadata.Bag, cause completion.Cause) {
	if _, won, err := s.arbiter.TryCommit(status, trailer, cause, s.clock.Now()); err != nil || !won {
		return
	}
	s.signalRecv()
	if s.controller != nil {
		s.controller.Stop()
	}
}

// sendAck confirms cumulative inbound delivery on the live generation. The
// acknowledgement is best-effort and may race a generation change: a write
// failure on a transport that has since been superseded is harmless, because
// the resume handshake re-exchanges watermarks, so only the current
// generation can be marked broken here.
func (s *Session) sendAck(t Transport, gen, seq uint64) {
	body, _ := json.Marshal(controlBody{Generation: gen, Delivered: seq, Acked: seq})
	ack := protocol.Frame{
		Version: protocol.CurrentVersion, Call: s.call, Sequence: 0,
		Direction: s.outbound, Kind: protocol.FrameAck, Payload: body,
	}
	if err := t.Write(ack); err != nil {
		s.markBrokenIfCurrent(t, gen)
	}
}

// markBrokenIfCurrent marks the session broken only when the transport that
// failed is still the bound generation. Failures of superseded transports
// must never poison a healthy replacement connection.
func (s *Session) markBrokenIfCurrent(t Transport, gen uint64) {
	s.mu.Lock()
	current := s.gen == gen && s.transport == t
	s.mu.Unlock()
	if current {
		s.markBroken()
	}
}

// sendPosition answers a resume handshake with this endpoint's current inbound
// delivery watermark, letting the peer release its replay buffer.
func (s *Session) sendPosition(t Transport, kind protocol.FrameKind) {
	s.mu.Lock()
	gen := s.gen
	delivered := s.deliveredSeq
	s.mu.Unlock()
	body, _ := json.Marshal(controlBody{Generation: gen, Delivered: delivered, Acked: delivered})
	frame := protocol.Frame{
		Version: protocol.CurrentVersion, Call: s.call, Sequence: 0,
		Direction: s.outbound, Kind: kind, Payload: body,
	}
	if err := t.Write(frame); err != nil {
		s.markBrokenIfCurrent(t, gen)
	}
}

func (s *Session) markBroken() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.broken {
		s.broken = true
		s.signalRecvLocked()
		s.failHandshakeLocked(s.openDone)
		s.failHandshakeLocked(s.resumeDone)
	}
}

func (s *Session) signalRecv() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.signalRecvLocked()
}

func (s *Session) signalRecvLocked() {
	select {
	case s.recvWake <- struct{}{}:
	default:
	}
}

func (s *Session) failHandshakeLocked(ch chan struct{}) {
	if ch == nil {
		return
	}
	select {
	case <-ch:
	default:
		close(ch)
	}
}

// trimReplayLocked drops frames whose sequence is at or below the confirmed
// watermark, keeping the remainder in original send order.
func (s *Session) trimReplayLocked(watermark uint64) {
	if watermark <= s.ackedSeq {
		return
	}
	s.ackedSeq = watermark
	kept := s.replay[:0]
	for _, frame := range s.replay {
		if frame.Sequence > watermark {
			kept = append(kept, frame)
		}
	}
	s.replay = kept
}

func isDataKind(kind protocol.FrameKind) bool {
	switch kind {
	case protocol.FrameHeader, protocol.FrameMessage, protocol.FrameHalfClose,
		protocol.FrameCancel, protocol.FrameTrailer, protocol.FrameFinal:
		return true
	default:
		return false
	}
}

func hasCapability(entries []protocol.MetadataEntry) bool {
	for _, entry := range entries {
		if entry.Key == CapabilityMetadataKey && string(entry.Value) == "true" {
			return true
		}
	}
	return false
}

func closeHandshake(ch chan struct{}) {
	select {
	case <-ch:
	default:
		close(ch)
	}
}

func isTransportError(err error) bool {
	return errors.Is(err, ErrTransportBroken) ||
		errors.Is(err, ErrFencedGeneration) ||
		errors.Is(err, ErrTransportClosed)
}

func finalError(final completion.Final) error {
	if final.Status.Success() {
		return ErrCallComplete
	}
	return errors.New(final.Status.Error())
}
