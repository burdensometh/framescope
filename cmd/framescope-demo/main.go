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
	for _, result := range []output{streamFlow(), deadlineFlow(), halfCloseFlow(), fanoutFlow()} {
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
	failing := map[string]string{
		"slow":         "downstream unavailable",
		"laggard":      "late failure",
		"replica-down": "replica unavailable",
	}
	invoker := bridge.InvokerFunc(func(_ context.Context, request bridge.Request, _ deadline.Budget) bridge.Receipt {
		status := protocol.OK()
		if message, failed := failing[request.Branch]; failed {
			status = protocol.ErrorStatus(protocol.CodeUnavailable, message)
		}
		return bridge.Receipt{Branch: request.Branch, Attempt: request.Attempt, Started: now, Finished: now, Value: request.Payload, Header: metadata.Empty(), Trailer: metadata.Empty(), Status: status, Committed: status.Success()}
	})
	fanout := bridge.NewFanout(deadline.RealClock{}, deadline.Budget{Deadline: now.Add(time.Minute), StartBy: now.Add(time.Minute)}, time.Second, invoker)
	plain := fanout.RunAll([]bridge.Request{{Branch: "fast", Payload: []byte("value")}, {Branch: "slow", Payload: []byte("ignored")}})

	// Call contract: at least two successes AND the designated primary
	// branch must succeed. The third branch fails late but its receipt and
	// the successful values are all retained.
	contract := bridge.QuorumWithPrimary(2, "primary")
	met := fanout.RunAllWithPolicy([]bridge.Request{
		{Branch: "primary", Payload: []byte("primary-value")},
		{Branch: "replica-ok", Payload: []byte("replica-value")},
		{Branch: "laggard", Payload: []byte("discarded?")},
	}, contract)
	// Same contract, but only the primary succeeds: the threshold is missed,
	// so the outward status is CONTRACT_UNMET, never PARTIAL.
	unmet := fanout.RunAllWithPolicy([]bridge.Request{
		{Branch: "primary", Payload: []byte("primary-only")},
		{Branch: "replica-down", Payload: []byte("")},
		{Branch: "laggard", Payload: []byte("")},
	}, contract)

	return output{Flow: "partial-receipt-merge", Result: map[string]any{
		// Backward-compatible plain three-way aggregation view.
		"status":           plain.Status.Code.String(),
		"successful_value": string(plain.Values["fast"]),
		"receipts":         len(plain.Receipts),
		"failures":         plain.Status.Details,
		// Composable aggregation contracts on the same fan-out kernel.
		"contract_met": map[string]any{
			"status":         met.Status.Code.String(),
			"contract_met":   met.ContractMet(),
			"factual_status": met.Factual.Code.String(),
			"primary_value":  string(met.Values["primary"]),
			"replica_value":  string(met.Values["replica-ok"]),
			"receipts":       len(met.Receipts),
			"unmet_clauses":  len(met.Contract.Decision.Unmet()),
		},
		"contract_unmet": map[string]any{
			"status":          unmet.Status.Code.String(),
			"contract_met":    unmet.ContractMet(),
			"factual_status":  unmet.Factual.Code.String(),
			"primary_value":   string(unmet.Values["primary"]),
			"receipts":        len(unmet.Receipts),
			"contract_reason": unmet.Status.Details["contract"],
			"failure_details": unmet.Status.Details,
		},
	}}
}

func must(err error) {
	if err != nil {
		panic(fmt.Sprintf("demo: %v", err))
	}
}
