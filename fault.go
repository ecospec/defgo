package defgo

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
)

type FaultCode string

const (
	FaultHTTPStatus           FaultCode = "HTTP_STATUS"
	FaultReqInputInvalid      FaultCode = "REQ_INPUT_INVALID"
	FaultReqBuildFailed       FaultCode = "REQ_BUILD_FAILED"
	FaultNetAborted           FaultCode = "NET_ABORTED"
	FaultNetTimeout           FaultCode = "NET_TIMEOUT"
	FaultNetUnreachable       FaultCode = "NET_UNREACHABLE"
	FaultNetBodyIncomplete    FaultCode = "NET_BODY_INCOMPLETE"
	FaultResMediaTypeInvalid  FaultCode = "RES_MEDIA_TYPE_INVALID"
	FaultResDecodeFailed      FaultCode = "RES_DECODE_FAILED"
	FaultResStructMismatch    FaultCode = "RES_STRUCT_MISMATCH"
	FaultExtInterceptorFailed FaultCode = "EXT_INTERCEPTOR_FAILED"
	FaultExtHookFailed        FaultCode = "EXT_HOOK_FAILED"
	FaultExtObserverFailed    FaultCode = "EXT_OBSERVER_FAILED"
	FaultCapBufferExceeded    FaultCode = "CAP_BUFFER_EXCEEDED"
	FaultEnvUnsupported       FaultCode = "ENV_UNSUPPORTED"
)

func (c FaultCode) Class() string {
	class, _, _ := strings.Cut(string(c), "_")
	return class
}

type ResponseMeta struct {
	Status        int
	Headers       http.Header
	URL           string
	Endpoint      string
	Attempt       int
	CorrelationID string
}

type Fault struct {
	Code          FaultCode
	Message       string
	Status        int
	Headers       http.Header
	URL           string
	Endpoint      string
	Attempt       int
	CorrelationID string
	Cause         error
}

func (f *Fault) Error() string {
	if f == nil {
		return "<nil>"
	}
	s := string(f.Code)
	if f.Status > 0 {
		s += fmt.Sprintf(" (%d)", f.Status)
	}
	if f.Message != "" {
		s += ": " + f.Message
	}
	if f.Cause != nil {
		s += ": " + f.Cause.Error()
	}
	return s
}

func (f *Fault) Unwrap() error {
	if f == nil {
		return nil
	}
	return f.Cause
}

func (f *Fault) WithMeta(meta ResponseMeta) *Fault {
	if f == nil {
		return nil
	}
	f.Status, f.Headers = meta.Status, meta.Headers.Clone()
	f.URL, f.Endpoint = meta.URL, meta.Endpoint
	f.Attempt, f.CorrelationID = meta.Attempt, meta.CorrelationID
	return f
}

func (f *Fault) Meta() ResponseMeta {
	if f == nil {
		return ResponseMeta{}
	}
	return ResponseMeta{
		Status: f.Status, Headers: f.Headers.Clone(), URL: f.URL,
		Endpoint: f.Endpoint, Attempt: f.Attempt, CorrelationID: f.CorrelationID,
	}
}

func (f *Fault) faultCode() FaultCode {
	if f == nil {
		return ""
	}
	return f.Code
}

type StatusFault[Err any] struct {
	*Fault
	Data Err
}

func (f *StatusFault[Err]) Error() string {
	if f == nil {
		return "<nil>"
	}
	return f.Fault.Error()
}

func (f *StatusFault[Err]) Unwrap() error {
	if f == nil || f.Fault == nil {
		return nil
	}
	return f.Fault
}

func (f *StatusFault[Err]) faultCode() FaultCode {
	if f != nil && f.Fault != nil && f.Fault.Code != "" {
		return f.Fault.Code
	}
	return FaultHTTPStatus
}

func NewFault(code FaultCode, message string, cause error) *Fault {
	return &Fault{Code: code, Message: message, Cause: cause}
}

func NewStatusFault[Err any](meta ResponseMeta, data Err, cause error) *StatusFault[Err] {
	return &StatusFault[Err]{
		Fault: NewFault(FaultHTTPStatus, fmt.Sprintf("HTTP status %d", meta.Status), cause).WithMeta(meta),
		Data:  data,
	}
}

type codedFault interface{ faultCode() FaultCode }

func CodeOf(err error) FaultCode {
	var f codedFault
	if errors.As(err, &f) {
		return f.faultCode()
	}
	return ""
}

func AsFault(err error) (*Fault, bool) {
	var f *Fault
	ok := errors.As(err, &f)
	return f, ok
}

func AsStatus[Err any](err error) (*StatusFault[Err], bool) {
	var f *StatusFault[Err]
	ok := errors.As(err, &f)
	return f, ok
}
