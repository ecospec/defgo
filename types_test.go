package defgo

import (
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"strings"
	"testing"

	"github.com/ecospec/defgo/internal/wire"
)

var _ http.RoundTripper = RoundTripperFunc(nil)

func TestBodyMarkersRoundTripperAndCallInfo(t *testing.T) {
	stream := StreamBody{Reader: io.NopCloser(strings.NewReader("body")), ContentType: "text/plain", ContentLength: 4}
	defer stream.Reader.Close()

	called := false
	body := MultipartBody{Build: func(w *multipart.Writer) error {
		called = true
		return w.WriteField("name", "value")
	}}
	w := multipart.NewWriter(io.Discard)
	if err := body.Build(w); err != nil || !called {
		t.Fatalf("multipart: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://api.test/", nil)
	if err != nil {
		t.Fatal(err)
	}
	want := &http.Response{StatusCode: 204}
	boom := errors.New("transport")
	transport := RoundTripperFunc(func(got *http.Request) (*http.Response, error) {
		if got != req {
			t.Fatal("request not forwarded")
		}
		return want, boom
	})
	got, err := transport.RoundTrip(req)
	if got != want || !errors.Is(err, boom) {
		t.Fatal("response or error not forwarded")
	}

	if _, ok := CallInfoFromContext(nil); ok {
		t.Fatal("nil context should have no CallInfo")
	}
	if _, ok := CallInfoFromContext(t.Context()); ok {
		t.Fatal("empty context should have no CallInfo")
	}
	meta := map[string]any{"k": "v"}
	ctx := WithCallInfo(t.Context(), CallInfo{Method: "GET", Path: "/", Meta: meta})
	meta["k"] = "mutated"
	info, ok := CallInfoFromContext(ctx)
	if !ok || info.Meta["k"] != "v" {
		t.Fatalf("CallInfo mutated: %+v", info)
	}
	info.Meta["k"] = "mutated2"
	again, _ := CallInfoFromContext(ctx)
	if again.Meta["k"] != "v" {
		t.Fatalf("CallInfo returned uncloned map: %+v", again)
	}
	if infoNil, ok := CallInfoFromContext(WithCallInfo(nil, CallInfo{Method: "HEAD"})); !ok || infoNil.Method != "HEAD" {
		t.Fatalf("WithCallInfo(nil) = %+v, %v", infoNil, ok)
	}

	if _, ok := wire.PeekCallInfo(nil); ok {
		t.Fatal("PeekCallInfo(nil) should be false")
	}
	if _, ok := wire.PeekCallInfo(t.Context()); ok {
		t.Fatal("PeekCallInfo(empty) should be false")
	}
	pv, ok := wire.PeekCallInfo(ctx)
	if !ok || pv.Method != "GET" || pv.Path != "/" || pv.Meta["k"] != "v" {
		t.Fatalf("PeekCallInfo(CallInfo) = %+v, %v", pv, ok)
	}
	var sharedID lazyID
	lazyMeta := map[string]any{"op": "create"}
	ctxShared := &callCtx{
		Context: t.Context(),
		lci: lazyCallInfo{
			shared:   &sharedID,
			static:   &callStatic{kind: "http", method: "POST", path: "/items", meta: lazyMeta},
			endpoint: "https://api.test", attempt: 2,
		},
	}
	pvShared, ok := wire.PeekCallInfo(ctxShared)
	if !ok || pvShared.Kind != "http" || pvShared.Method != "POST" || pvShared.Path != "/items" ||
		pvShared.Endpoint != "https://api.test" || pvShared.Attempt != 2 ||
		pvShared.CorrelationID == "" || pvShared.CorrelationID != sharedID.get() || pvShared.Meta["op"] != "create" {
		t.Fatalf("PeekCallInfo(shared lazyCallInfo) = %+v, %v", pvShared, ok)
	}
	ctxOwn := &callCtx{
		Context: t.Context(),
		lci: lazyCallInfo{
			static:   &callStatic{kind: "sse", method: "GET", path: "/events", meta: lazyMeta},
			endpoint: "https://sse.test", attempt: 1,
		},
	}
	pvOwn, ok := wire.PeekCallInfo(ctxOwn)
	pvOwn2, _ := wire.PeekCallInfo(ctxOwn)
	if !ok || pvOwn.Kind != "sse" || pvOwn.CorrelationID == "" || pvOwn.CorrelationID != pvOwn2.CorrelationID || pvOwn.Meta["op"] != "create" {
		t.Fatalf("PeekCallInfo(own lazyCallInfo) = %+v, %+v, %v", pvOwn, pvOwn2, ok)
	}
}
