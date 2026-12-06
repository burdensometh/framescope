package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"framescope/bridge"
	"framescope/call"
	"framescope/deadline"
	"framescope/metadata"
	"framescope/protocol"
	"framescope/resume"
)

type output struct {
	Flow   string         `json:"flow"`
	Result map[string]any `json:"result"`
}

func main() {
	enc := json.NewEncoder(os.Stdout)
	enc.SetEscapeHTML(false)
	for _, result := range []output{streamFlow(), deadlineFlow(), halfCloseFlow(), fanoutFlow(), resumeFlow()} {
		if err := enc.Encode(result); err != nil {
			panic(err)
		}
	}
}

func streamFlow() output {
	client, server, err := call.Pair(call.Options{ID: "demo-client"}, call.Options{ID: "demo-server"})
	must(err)
	must(server.AddHeader("content-type", []byte("application/framescope")))
	must(client.Send([]byte("ping")))
	request, err := server.Recv()
	must(err)
	must(server.Send([]byte("pong:" + string(request))))
	response, err := client.Recv()
	must(err)
	trailer := metadata.NewBuilder(1024)
	must(trailer.Add("receipt", []byte("committed")))
	_, _, err = server.Complete(protocol.OK(), trailer.Seal())
	must(err)
	final := client.Wait()
	return output{Flow: "stream-open-exchange", Result: map[string]any{"response": string(response), "header_keys": client.Header().Keys(), "status": final.Status.Code.String(), "trailer_keys": final.Trailer.Keys()}}
}

func deadlineFlow() output {
	now := time.Unix(1700000000, 0)
	budget, err := deadline.Compute(now, deadline.Request{Parent: now.Add(8 * time.Second), Timeout: 5 * time.Second, ReturnReserve: time.Second, MinimumWork: time.Second})
	must(err)
	return output{Flow: "proxy-deadline-fanout", Result: map[string]any{"source": budget.Source.String(), "deadline_unix": budget.Deadline.Unix(), "start_by_unix": budget.StartBy.Unix(), "reserved_ms": budget.Reserve.Milliseconds()}}
}

func halfCloseFlow() output {
	client, server, _ := call.Pair(call.Options{ID: "half-client"}, call.Options{ID: "half-server"})
	must(client.Send([]byte("request")))
	must(client.CloseSend())
	_, err := server.Recv()
	must(err)
	must(server.Send([]byte("after-half-close")))
	response, err := client.Recv()
	must(err)
	return output{Flow: "half-close-cancel-complete", Result: map[string]any{"response": string(response), "client_state": client.State().String(), "server_state": server.State().String()}}
}

func fanoutFlow() output {
	now := time.Now()
	invoker := bridge.InvokerFunc(func(_ context.Context, request bridge.Request, _ deadline.Budget) bridge.Receipt {
		status := protocol.OK()
		if request.Branch == "slow" {
			status = protocol.ErrorStatus(protocol.CodeUnavailable, "downstream unavailable")
		}
		return bridge.Receipt{Branch: request.Branch, Attempt: request.Attempt, Started: now, Finished: now, Value: request.Payload, Header: metadata.Empty(), Trailer: metadata.Empty(), Status: status, Committed: status.Success()}
	})
	fanout := bridge.NewFanout(deadline.RealClock{}, deadline.Budget{Deadline: now.Add(time.Minute), StartBy: now.Add(time.Minute)}, time.Second, invoker)
	result := fanout.RunAll([]bridge.Request{{Branch: "fast", Payload: []byte("value")}, {Branch: "slow", Payload: []byte("ignored")}})
	return output{Flow: "partial-receipt-merge", Result: map[string]any{"status": result.Status.Code.String(), "successful_value": string(result.Values["fast"]), "receipts": len(result.Receipts), "failures": result.Status.Details}}
}

func must(err error) {
	if err != nil {
		panic(fmt.Sprintf("demo: %v", err))
	}
}

// resumeFlow shows one logical call surviving a severed connection: the
// acknowledged first message is not replayed, while messages buffered during
// the outage and the final frame resume in order on a new generation.
func resumeFlow() output {
	net := resume.NewMemNetwork()
	a, b := net.Pipe()
	client, err := resume.NewSession(resume.Config{Call: "resume-call", Outbound: protocol.ClientToServer, ResumeSupported: true})
	must(err)
	server, err := resume.NewSession(resume.Config{Call: "resume-call", Outbound: protocol.ServerToClient, ResumeSupported: true})
	must(err)
	must(client.Open(a))
	must(server.Open(b))
	waitFor(func() bool { return client.Opened() })
	waitFor(func() bool { return server.Opened() })
	must(client.Send(protocol.Frame{Kind: protocol.FrameMessage, Payload: []byte("m1")}))
	first, err := server.Recv()
	must(err)

	net.Break()
	client.Break()
	server.Break()
	for _, payload := range []string{"m2", "m3"} {
		if err := client.Send(protocol.Frame{Kind: protocol.FrameMessage, Payload: []byte(payload)}); !errors.Is(err, resume.ErrTransportBroken) {
			must(err)
		}
	}
	if err := client.CommitFinal(protocol.OK(), nil); !errors.Is(err, resume.ErrTransportBroken) {
		must(err)
	}

	a2, b2 := net.Reconnect()
	done := make(chan error, 1)
	go func() { done <- client.Resume(a2) }()
	must(server.Resume(b2))
	must(<-done)

	var replayed []string
	var finalCode string
	for {
		frame, err := server.Recv()
		if err != nil {
			must(err)
		}
		if frame.Kind == protocol.FrameFinal {
			finalCode = frame.Status.Code.String()
			break
		}
		replayed = append(replayed, string(frame.Payload))
	}
	return output{Flow: "resumable-stream-reconnect", Result: map[string]any{
		"call_id":            client.ID(),
		"generation":         client.Generation(),
		"first_message":      string(first.Payload),
		"replayed_messages":  replayed,
		"final_status":       finalCode,
		"deadline_restarted": false,
	}}
}

func waitFor(cond func() bool) {
	deadlineAt := time.Now().Add(time.Second)
	for !cond() && time.Now().Before(deadlineAt) {
		time.Sleep(time.Millisecond)
	}
	if !cond() {
		panic("demo: handshake timeout")
	}
}
