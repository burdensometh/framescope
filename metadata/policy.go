package metadata

import (
	"sort"
	"strings"
)

type Action uint8

const (
	Drop Action = iota
	Forward
	Append
	Replace
)

// Policy decides how metadata crosses a proxy hop.
type Policy struct {
	Default Action
	Rules   map[string]Action
}

func DefaultProxyPolicy() Policy {
	return Policy{
		Default: Forward,
		Rules: map[string]Action{
			"authorization": Drop,
			"connection":    Drop,
			"traceparent":   Replace,
			"baggage":       Append,
		},
	}
}

func (p Policy) ActionFor(key string) Action {
	key = normalize(key)
	if action, ok := p.Rules[key]; ok {
		return action
	}
	return p.Default
}

func (p Policy) Apply(incoming Bag, local Bag) Bag {
	b := NewBuilder(incoming.Size() + local.Size() + 1024)
	keySet := map[string]struct{}{}
	for _, key := range incoming.Keys() {
		keySet[key] = struct{}{}
	}
	for _, key := range local.Keys() {
		keySet[key] = struct{}{}
	}
	keys := make([]string, 0, len(keySet))
	for key := range keySet {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		switch p.ActionFor(key) {
		case Drop:
			continue
		case Replace:
			for _, value := range local.Get(key) {
				_ = b.Add(key, value.Bytes)
			}
		case Append:
			for _, value := range incoming.Get(key) {
				_ = b.Add(key, value.Bytes)
			}
			for _, value := range local.Get(key) {
				_ = b.Add(key, value.Bytes)
			}
		case Forward:
			values := incoming.Get(key)
			if len(values) == 0 {
				values = local.Get(key)
			}
			for _, value := range values {
				_ = b.Add(key, value.Bytes)
			}
		}
	}
	return b.Seal()
}

func IsHopByHop(key string) bool {
	switch strings.ToLower(key) {
	case "connection", "keep-alive", "proxy-authenticate", "proxy-authorization", "te", "trailer", "transfer-encoding", "upgrade":
		return true
	default:
		return false
	}
}
