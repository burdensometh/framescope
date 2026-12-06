package protocol

import "fmt"

type Code uint16

const (
	CodeOK Code = iota + 1
	CodeCanceled
	CodeDeadlineExceeded
	CodeInvalidArgument
	CodeUnavailable
	CodeInternal
	CodePartial
	// CodeContractUnmet means a fan-out aggregation contract (for example
	// "at least two successes and the primary branch must succeed") was
	// evaluated against the complete receipt set and failed. It is a hard
	// failure: a partial factual mix must never be reported as CodePartial
	// once the caller asked for a threshold contract.
	CodeContractUnmet
)

// Semantic aliases for CodeContractUnmet, kept for callers that prefer the
// gRPC-style or threshold vocabulary. They share the same numeric value.
const (
	CodeFailedPrecondition = CodeContractUnmet
	CodeThresholdNotMet    = CodeContractUnmet
	CodeQuorumNotMet       = CodeContractUnmet
	CodePolicyViolation    = CodeContractUnmet
)

func (c Code) String() string {
	switch c {
	case CodeOK:
		return "OK"
	case CodeCanceled:
		return "CANCELED"
	case CodeDeadlineExceeded:
		return "DEADLINE_EXCEEDED"
	case CodeInvalidArgument:
		return "INVALID_ARGUMENT"
	case CodeUnavailable:
		return "UNAVAILABLE"
	case CodeInternal:
		return "INTERNAL"
	case CodePartial:
		return "PARTIAL"
	case CodeContractUnmet:
		return "CONTRACT_UNMET"
	default:
		return "UNKNOWN"
	}
}

type Status struct {
	Code    Code              `json:"code"`
	Message string            `json:"message,omitempty"`
	Details map[string]string `json:"details,omitempty"`
}

func OK() Status { return Status{Code: CodeOK} }

func ErrorStatus(code Code, message string) Status {
	return Status{Code: code, Message: message}
}

func (s Status) IsZero() bool  { return s.Code == 0 }
func (s Status) Success() bool { return s.Code == CodeOK }

func (s Status) Error() string {
	if s.IsZero() || s.Success() {
		return ""
	}
	if s.Message == "" {
		return s.Code.String()
	}
	return fmt.Sprintf("%s: %s", s.Code, s.Message)
}

func (s Status) Clone() Status {
	out := s
	if s.Details != nil {
		out.Details = make(map[string]string, len(s.Details))
		for k, v := range s.Details {
			out.Details[k] = v
		}
	}
	return out
}
