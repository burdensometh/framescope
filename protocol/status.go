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
)

// CodeUnknown marks a status code whose spelling is not part of the known
// vocabulary (for example a code carried by a v1 log). The original spelling
// is preserved alongside the status, typically in Status.Details.
const CodeUnknown Code = 0xFFFF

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
	case CodeUnknown:
		return "UNKNOWN"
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
