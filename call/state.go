package call

import "fmt"

type State uint8

const (
	StateOpen State = iota + 1
	StateLocalHalfClosed
	StateRemoteHalfClosed
	StateBothHalfClosed
	StateFinal
)

func (s State) String() string {
	switch s {
	case StateOpen:
		return "open"
	case StateLocalHalfClosed:
		return "local-half-closed"
	case StateRemoteHalfClosed:
		return "remote-half-closed"
	case StateBothHalfClosed:
		return "both-half-closed"
	case StateFinal:
		return "final"
	default:
		return "unknown"
	}
}

func closeLocal(s State) (State, error) {
	switch s {
	case StateOpen:
		return StateLocalHalfClosed, nil
	case StateRemoteHalfClosed:
		return StateBothHalfClosed, nil
	case StateLocalHalfClosed, StateBothHalfClosed:
		return s, nil
	default:
		return s, fmt.Errorf("call: cannot half-close from %s", s)
	}
}

func closeRemote(s State) (State, error) {
	switch s {
	case StateOpen:
		return StateRemoteHalfClosed, nil
	case StateLocalHalfClosed:
		return StateBothHalfClosed, nil
	case StateRemoteHalfClosed, StateBothHalfClosed:
		return s, nil
	default:
		return s, fmt.Errorf("call: cannot observe remote half-close from %s", s)
	}
}
