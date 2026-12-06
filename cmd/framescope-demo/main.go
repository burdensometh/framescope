package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"framescope/bridge"
	"framescope/call"
	"framescope/deadline"
	"framescope/metadata"
	"framescope/protocol"
)

type output struct {
	Flow   string         `json:"flow"`
	Result map[string]any `json:"result"`
}

func main() {
	enc := json.NewEncoder(os.Stdout)
	enc.SetEscapeHTML(false)
	for _, result := range []output{streamFlow(), deadlineFlow(), halfCloseFlow(), fanoutFlow(), hedgeFlow()} {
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

func hedgeFlow() output {
	now := time.Now()
	invoker := bridge.InvokerFunc(func(ctx context.Context, request bridge.Request, _ deadline.Budget) bridge.Receipt {
		started := time.Now()
		if request.Attempt == bridge.HedgePrimaryAttempt {
			// The primary is deliberately slow; cancellation after the backup
			// wins surfaces as an explainable CANCELED receipt.
			select {
			case <-time.After(250 * time.Millisecond):
				return bridge.Receipt{Branch: request.Branch, Attempt: request.Attempt, Started: started, Finished: time.Now(), Value: []byte("primary-slow"), Status: protocol.OK(), Header: metadata.Empty(), Trailer: metadata.Empty(), Committed: true}
			case <-ctx.Done():
				return bridge.Receipt{Branch: request.Branch, Attempt: request.Attempt, Started: started, Finished: time.Now(), Status: protocol.ErrorStatus(protocol.CodeCanceled, ctx.Err().Error()), Header: metadata.Empty(), Trailer: metadata.Empty()}
			}
		}
		return bridge.Receipt{Branch: request.Branch, Attempt: request.Attempt, Started: started, Finished: time.Now(), Value: []byte("hedge-fast"), Status: protocol.OK(), Header: metadata.Empty(), Trailer: metadata.Empty(), Committed: true}
	})
	hedger := bridge.NewHedger(deadline.RealClock{}, deadline.Budget{Deadline: now.Add(5 * time.Second)}, 200*time.Millisecond, invoker, bridge.HedgePolicy{Delay: 60 * time.Millisecond})
	outcome := hedger.HedgeOutcome(context.Background(), bridge.Request{Branch: "latency-critical", MinimumWork: 10 * time.Millisecond})
	receipts := make([]map[string]any, 0, len(outcome.Receipts))
	for _, receipt := range outcome.Receipts {
		receipts = append(receipts, map[string]any{"attempt": int(receipt.Attempt), "code": receipt.Status.Code.String(), "message": receipt.Status.Message, "committed": receipt.Committed})
	}
	return output{Flow: "budget-constrained-hedge", Result: map[string]any{
		"status":         outcome.Status.Code.String(),
		"committed":      outcome.Committed,
		"winner_attempt": int(outcome.Winner.Attempt),
		"winner_value":   string(outcome.Value()),
		"hedge_state":    outcome.Hedge.String(),
		"receipts":       receipts,
	}}
}

func must(err error) {
	if err != nil {
		panic(fmt.Sprintf("demo: %v", err))
	}
}
