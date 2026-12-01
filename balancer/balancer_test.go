package balancer

import (
	"errors"
	"reflect"
	"testing"
	"time"
)

func TestClassifyHTTPStatus(t *testing.T) {
	for _, tt := range []struct {
		status int
		want   PickFaultCode
	}{
		{0, PickFaultOK}, {200, PickFaultOK}, {400, PickFaultOK}, {404, PickFaultOK},
		{429, PickFaultUnavailable}, {499, PickFaultOK}, {500, PickFaultHTTP},
		{501, PickFaultHTTP}, {502, PickFaultUnavailable}, {503, PickFaultUnavailable},
		{504, PickFaultUnavailable}, {505, PickFaultHTTP}, {599, PickFaultHTTP},
	} {
		if got := ClassifyHTTPStatus(tt.status); got != tt.want {
			t.Errorf("status %d: %q, want %q", tt.status, got, tt.want)
		}
	}
	want := []PickFaultCode{"", "NET_UNREACHABLE", "NET_UNAVAILABLE", "NET_TIMEOUT", "HTTP_STATUS"}
	got := []PickFaultCode{PickFaultOK, PickFaultUnreachable, PickFaultUnavailable, PickFaultTimeout, PickFaultHTTP}
	if !reflect.DeepEqual(got, want) || ErrNoCandidate.Error() != "defgo/balancer: no candidate endpoint available" {
		t.Fatal("contract constants")
	}
}

func TestBalancerFunc(t *testing.T) {
	info := PickInfo{Members: []EndpointMember{{URL: "https://api.test/", Weight: 2}}, Method: "GET", Path: "/orders", Attempt: 1, Meta: map[string]any{"key": "value"}}
	done := DoneInfo{Attempted: true, Code: PickFaultTimeout, Status: 504, Duration: time.Second, Err: ErrNoCandidate}
	started, ended, finished := false, false, false
	var b Balancer = BalancerFunc(func(got PickInfo) (PickResult, error) {
		if !reflect.DeepEqual(got, info) {
			t.Fatal("PickInfo not forwarded")
		}
		return PickResult{Endpoint: info.Members[0].URL, Start: func() { started = true }, End: func(got DoneInfo) { ended = reflect.DeepEqual(got, done) }, Done: func(got DoneInfo) { finished = reflect.DeepEqual(got, done) }}, nil
	})
	result, err := b.Pick(info)
	if err != nil || result.Endpoint != info.Members[0].URL {
		t.Fatalf("Pick: %+v %v", result, err)
	}
	result.Start()
	result.End(done)
	result.Done(done)
	if !started || !ended || !finished {
		t.Fatal("callback contract")
	}
	_, err = BalancerFunc(func(PickInfo) (PickResult, error) { return PickResult{}, ErrNoCandidate }).Pick(info)
	if !errors.Is(err, ErrNoCandidate) {
		t.Fatal("error not forwarded")
	}
}
