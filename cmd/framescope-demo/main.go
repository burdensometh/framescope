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
	for _, result := range []output{streamFlow(), deadlineFlow(), halfCloseFlow(), cancelReceiptFlow(), fanoutFlow()} {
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

func cancelReceiptFlow() output {
	tree := call.NewTree()
	root, err := call.New(call.Options{ID: "root", Tree: tree})
	must(err)
	child, err := call.New(call.Options{ID: "child", Parent: "root", Tree: tree})
	must(err)
	grand, err := call.New(call.Options{ID: "grand", Parent: "child", Tree: tree})
	must(err)
	root.Cancel("user hung up")
	chain := map[string]any{}
	for _, c := range []*call.Call{root, child, grand} {
		receipt, ok := c.Receipt()
		if !ok {
			panic("demo: missing cancellation receipt")
		}
		chain[string(c.ID())] = map[string]any{
			"cause_id": string(receipt.ID),
			"direct":   receipt.Direct.String(),
			"root":     receipt.Root.String(),
			"origin":   string(receipt.Origin),
			"hop":      string(receipt.Hop),
		}
	}
	return output{Flow: "structured-cancel-receipt", Result: map[string]any{"chain": chain}}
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
