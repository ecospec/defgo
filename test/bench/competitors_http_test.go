package bench

import (
	"bytes"
	jsonv2 "encoding/json/v2"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/carlmjohnson/requests"
	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/defgotest"
	"github.com/go-resty/resty/v2"
	"github.com/hashicorp/go-retryablehttp"
	"github.com/imroc/req/v3"
)

func newJSONResponseRT(body string) http.RoundTripper {
	return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		if req.Body != nil {
			_, _ = io.Copy(io.Discard, req.Body)
			_ = req.Body.Close()
		}
		return &http.Response{
			StatusCode:    http.StatusOK,
			Header:        http.Header{"Content-Type": {"application/json"}},
			Body:          io.NopCloser(strings.NewReader(body)),
			ContentLength: int64(len(body)),
			Request:       req,
		}, nil
	})
}

func newVerifiedBoundPostRT(body string, lastPath, lastQuery, lastTenant *string) http.RoundTripper {
	return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		*lastPath = req.URL.Path
		*lastQuery = req.URL.RawQuery
		*lastTenant = req.Header.Get("X-Tenant")
		if req.Body != nil {
			_, _ = io.Copy(io.Discard, req.Body)
			_ = req.Body.Close()
		}
		return &http.Response{
			StatusCode:    http.StatusOK,
			Header:        http.Header{"Content-Type": {"application/json"}},
			Body:          io.NopCloser(strings.NewReader(body)),
			ContentLength: int64(len(body)),
			Request:       req,
		}, nil
	})
}

func newRetry503MockRT(calls *atomic.Int64, body string) http.RoundTripper {
	return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		if req.Body != nil {
			_, _ = io.Copy(io.Discard, req.Body)
			_ = req.Body.Close()
		}
		if calls.Add(1)%2 == 1 {
			return &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Header:     make(http.Header),
				Body:       http.NoBody,
				Request:    req,
			}, nil
		}
		return &http.Response{
			StatusCode:    http.StatusOK,
			Header:        http.Header{"Content-Type": {"application/json"}},
			Body:          io.NopCloser(strings.NewReader(body)),
			ContentLength: int64(len(body)),
			Request:       req,
		}, nil
	})
}

func BenchmarkCompetitorsInMemoryGETJSON(b *testing.B) {
	const endpoint = "http://memory.example.com"
	want := order{ID: "ord-1", Status: "paid", TotalCents: 4200}
	rt := newJSONResponseRT(orderJSON)

	b.Run("defgo", func(b *testing.B) {
		client := defgo.NewClient(defgo.WithEndpoints(endpoint), defgo.WithTransport(rt))
		op := defgo.GET[struct{}, order]("/orders/ord-1")
		ctx := b.Context()
		b.ReportAllocs()
		b.SetBytes(int64(len(orderJSON)))
		for b.Loop() {
			got, err := op.Do(ctx, client, struct{}{})
			if err != nil || got != want {
				b.Fatalf("got=%+v err=%v", got, err)
			}
		}
	})

	b.Run("resty", func(b *testing.B) {
		client := resty.New().SetBaseURL(endpoint).SetTransport(rt).SetDisableWarn(true)
		ctx := b.Context()
		b.ReportAllocs()
		b.SetBytes(int64(len(orderJSON)))
		for b.Loop() {
			var got order
			resp, err := client.R().SetContext(ctx).SetResult(&got).Get("/orders/ord-1")
			if err != nil || resp.StatusCode() != http.StatusOK || got != want {
				b.Fatalf("status=%v got=%+v err=%v", resp.StatusCode(), got, err)
			}
		}
	})

	b.Run("req", func(b *testing.B) {
		client := req.C().SetBaseURL(endpoint)
		client.GetClient().Transport = rt
		ctx := b.Context()
		b.ReportAllocs()
		b.SetBytes(int64(len(orderJSON)))
		for b.Loop() {
			var got order
			resp, err := client.R().SetContext(ctx).SetSuccessResult(&got).Get("/orders/ord-1")
			if err != nil || resp.StatusCode != http.StatusOK || got != want {
				b.Fatalf("status=%v got=%+v err=%v", resp.StatusCode, got, err)
			}
		}
	})

	b.Run("retryablehttp", func(b *testing.B) {
		rc := retryablehttp.NewClient()
		rc.Logger = nil
		rc.RetryMax = 0
		rc.HTTPClient = &http.Client{Transport: rt}
		ctx := b.Context()
		b.ReportAllocs()
		b.SetBytes(int64(len(orderJSON)))
		for b.Loop() {
			r, err := retryablehttp.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/orders/ord-1", nil)
			if err != nil {
				b.Fatal(err)
			}
			resp, err := rc.Do(r)
			if err != nil {
				b.Fatal(err)
			}
			var got order
			err = jsonv2.UnmarshalRead(io.LimitReader(resp.Body, 64<<20), &got)
			closeErr := drainAndClose(resp.Body, 4096)
			if err != nil || closeErr != nil || resp.StatusCode != http.StatusOK || got != want {
				b.Fatalf("status=%d got=%+v decode=%v close=%v", resp.StatusCode, got, err, closeErr)
			}
		}
	})

	b.Run("requests", func(b *testing.B) {
		hc := &http.Client{Transport: rt}
		ctx := b.Context()
		b.ReportAllocs()
		b.SetBytes(int64(len(orderJSON)))
		for b.Loop() {
			var got order
			err := requests.URL(endpoint).Client(hc).Path("/orders/ord-1").ToJSON(&got).Fetch(ctx)
			if err != nil || got != want {
				b.Fatalf("got=%+v err=%v", got, err)
			}
		}
	})

	b.Run("nethttp", func(b *testing.B) {
		hc := &http.Client{Transport: rt}
		ctx := b.Context()
		b.ReportAllocs()
		b.SetBytes(int64(len(orderJSON)))
		for b.Loop() {
			r, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/orders/ord-1", nil)
			if err != nil {
				b.Fatal(err)
			}
			resp, err := hc.Do(r)
			if err != nil {
				b.Fatal(err)
			}
			var got order
			err = jsonv2.UnmarshalRead(io.LimitReader(resp.Body, 64<<20), &got)
			closeErr := drainAndClose(resp.Body, 4096)
			if err != nil || closeErr != nil || resp.StatusCode != http.StatusOK || got != want {
				b.Fatalf("status=%d got=%+v decode=%v close=%v", resp.StatusCode, got, err, closeErr)
			}
		}
	})
}

func BenchmarkCompetitorsInMemoryBoundPOSTJSON(b *testing.B) {
	const endpoint = "http://memory.example.com"
	want := order{ID: "ord-1", Status: "paid", TotalCents: 4200}
	payload := boundPostPayload{SKU: "sku-9", Quantity: 2, Note: "rush"}

	assertWire := func(b *testing.B, gotPath, gotQuery, gotTenant string) {
		b.Helper()
		if gotPath != "/orders/ord-1" || gotQuery != "dry_run=true" || gotTenant != "acme" {
			b.Fatalf("unexpected wire request path=%q query=%q tenant=%q", gotPath, gotQuery, gotTenant)
		}
	}

	b.Run("defgo", func(b *testing.B) {
		var gotPath, gotQuery, gotTenant string
		rt := newVerifiedBoundPostRT(orderJSON, &gotPath, &gotQuery, &gotTenant)
		client := defgo.NewClient(defgo.WithEndpoints(endpoint), defgo.WithTransport(rt))
		op := defgo.POST[boundPostIn, order]("/orders/{id}")
		in := boundPostIn{ID: "ord-1", DryRun: true, Tenant: "acme", Body: payload}
		ctx := b.Context()
		b.ReportAllocs()
		b.SetBytes(int64(len(orderJSON)))
		for b.Loop() {
			got, err := op.Do(ctx, client, in)
			if err != nil || got != want {
				b.Fatalf("got=%+v err=%v", got, err)
			}
		}
		assertWire(b, gotPath, gotQuery, gotTenant)
	})

	b.Run("resty", func(b *testing.B) {
		var gotPath, gotQuery, gotTenant string
		rt := newVerifiedBoundPostRT(orderJSON, &gotPath, &gotQuery, &gotTenant)
		client := resty.New().SetBaseURL(endpoint).SetTransport(rt).SetDisableWarn(true)
		ctx := b.Context()
		b.ReportAllocs()
		b.SetBytes(int64(len(orderJSON)))
		for b.Loop() {
			var got order
			resp, err := client.R().
				SetContext(ctx).
				SetPathParam("id", "ord-1").
				SetQueryParam("dry_run", "true").
				SetHeader("X-Tenant", "acme").
				SetBody(payload).
				SetResult(&got).
				Post("/orders/{id}")
			if err != nil || resp.StatusCode() != http.StatusOK || got != want {
				b.Fatalf("status=%v got=%+v err=%v", resp.StatusCode(), got, err)
			}
		}
		assertWire(b, gotPath, gotQuery, gotTenant)
	})

	b.Run("req", func(b *testing.B) {
		var gotPath, gotQuery, gotTenant string
		rt := newVerifiedBoundPostRT(orderJSON, &gotPath, &gotQuery, &gotTenant)
		client := req.C().SetBaseURL(endpoint)
		client.GetClient().Transport = rt
		ctx := b.Context()
		b.ReportAllocs()
		b.SetBytes(int64(len(orderJSON)))
		for b.Loop() {
			var got order
			resp, err := client.R().
				SetContext(ctx).
				SetPathParam("id", "ord-1").
				SetQueryParam("dry_run", "true").
				SetHeader("X-Tenant", "acme").
				SetBodyJsonMarshal(payload).
				SetSuccessResult(&got).
				Post("/orders/{id}")
			if err != nil || resp.StatusCode != http.StatusOK || got != want {
				b.Fatalf("status=%v got=%+v err=%v", resp.StatusCode, got, err)
			}
		}
		assertWire(b, gotPath, gotQuery, gotTenant)
	})

	b.Run("retryablehttp", func(b *testing.B) {
		var gotPath, gotQuery, gotTenant string
		rt := newVerifiedBoundPostRT(orderJSON, &gotPath, &gotQuery, &gotTenant)
		rc := retryablehttp.NewClient()
		rc.Logger = nil
		rc.RetryMax = 0
		rc.HTTPClient = &http.Client{Transport: rt}
		ctx := b.Context()
		b.ReportAllocs()
		b.SetBytes(int64(len(orderJSON)))
		for b.Loop() {
			rawBody, err := jsonv2.Marshal(payload)
			if err != nil {
				b.Fatal(err)
			}
			q := url.Values{"dry_run": {"true"}}.Encode()
			r, err := retryablehttp.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/orders/"+url.PathEscape("ord-1")+"?"+q, rawBody)
			if err != nil {
				b.Fatal(err)
			}
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set("X-Tenant", "acme")
			resp, err := rc.Do(r)
			if err != nil {
				b.Fatal(err)
			}
			var got order
			err = jsonv2.UnmarshalRead(io.LimitReader(resp.Body, 64<<20), &got)
			closeErr := drainAndClose(resp.Body, 4096)
			if err != nil || closeErr != nil || resp.StatusCode != http.StatusOK || got != want {
				b.Fatalf("status=%d got=%+v decode=%v close=%v", resp.StatusCode, got, err, closeErr)
			}
		}
		assertWire(b, gotPath, gotQuery, gotTenant)
	})

	b.Run("requests", func(b *testing.B) {
		var gotPath, gotQuery, gotTenant string
		rt := newVerifiedBoundPostRT(orderJSON, &gotPath, &gotQuery, &gotTenant)
		hc := &http.Client{Transport: rt}
		ctx := b.Context()
		b.ReportAllocs()
		b.SetBytes(int64(len(orderJSON)))
		for b.Loop() {
			var got order
			err := requests.URL(endpoint).
				Client(hc).
				Pathf("/orders/%s", "ord-1").
				Param("dry_run", "true").
				Header("X-Tenant", "acme").
				BodyJSON(&payload).
				ToJSON(&got).
				Fetch(ctx)
			if err != nil || got != want {
				b.Fatalf("got=%+v err=%v", got, err)
			}
		}
		assertWire(b, gotPath, gotQuery, gotTenant)
	})

	b.Run("nethttp", func(b *testing.B) {
		var gotPath, gotQuery, gotTenant string
		rt := newVerifiedBoundPostRT(orderJSON, &gotPath, &gotQuery, &gotTenant)
		hc := &http.Client{Transport: rt}
		ctx := b.Context()
		b.ReportAllocs()
		b.SetBytes(int64(len(orderJSON)))
		for b.Loop() {
			rawBody, err := jsonv2.Marshal(payload)
			if err != nil {
				b.Fatal(err)
			}
			q := url.Values{"dry_run": {"true"}}.Encode()
			r, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/orders/"+url.PathEscape("ord-1")+"?"+q, bytes.NewReader(rawBody))
			if err != nil {
				b.Fatal(err)
			}
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set("X-Tenant", "acme")
			resp, err := hc.Do(r)
			if err != nil {
				b.Fatal(err)
			}
			var got order
			err = jsonv2.UnmarshalRead(io.LimitReader(resp.Body, 64<<20), &got)
			closeErr := drainAndClose(resp.Body, 4096)
			if err != nil || closeErr != nil || resp.StatusCode != http.StatusOK || got != want {
				b.Fatalf("status=%d got=%+v decode=%v close=%v", resp.StatusCode, got, err, closeErr)
			}
		}
		assertWire(b, gotPath, gotQuery, gotTenant)
	})
}

func BenchmarkCompetitorsKeepAliveGETJSON(b *testing.B) {
	want := order{ID: "ord-1", Status: "paid", TotalCents: 4200}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, orderJSON)
	}))
	defer server.Close()

	b.Run("defgo", func(b *testing.B) {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		defer tr.CloseIdleConnections()
		client := defgo.NewClient(defgo.WithEndpoints(server.URL), defgo.WithTransport(tr))
		op := defgo.GET[struct{}, order]("/orders/ord-1")
		ctx := b.Context()
		b.ReportAllocs()
		b.SetBytes(int64(len(orderJSON)))
		for b.Loop() {
			got, err := op.Do(ctx, client, struct{}{})
			if err != nil || got != want {
				b.Fatalf("got=%+v err=%v", got, err)
			}
		}
	})

	b.Run("resty", func(b *testing.B) {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		defer tr.CloseIdleConnections()
		client := resty.NewWithClient(&http.Client{Transport: tr}).SetBaseURL(server.URL).SetDisableWarn(true)
		ctx := b.Context()
		b.ReportAllocs()
		b.SetBytes(int64(len(orderJSON)))
		for b.Loop() {
			var got order
			resp, err := client.R().SetContext(ctx).SetResult(&got).Get("/orders/ord-1")
			if err != nil || resp.StatusCode() != http.StatusOK || got != want {
				b.Fatalf("status=%v got=%+v err=%v", resp.StatusCode(), got, err)
			}
		}
	})

	b.Run("req", func(b *testing.B) {
		client := req.C().SetBaseURL(server.URL)
		defer client.CloseIdleConnections()
		ctx := b.Context()
		b.ReportAllocs()
		b.SetBytes(int64(len(orderJSON)))
		for b.Loop() {
			var got order
			resp, err := client.R().SetContext(ctx).SetSuccessResult(&got).Get("/orders/ord-1")
			if err != nil || resp.StatusCode != http.StatusOK || got != want {
				b.Fatalf("status=%v got=%+v err=%v", resp.StatusCode, got, err)
			}
		}
	})

	b.Run("retryablehttp", func(b *testing.B) {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		defer tr.CloseIdleConnections()
		rc := retryablehttp.NewClient()
		rc.Logger = nil
		rc.RetryMax = 0
		rc.HTTPClient = &http.Client{Transport: tr}
		ctx := b.Context()
		b.ReportAllocs()
		b.SetBytes(int64(len(orderJSON)))
		for b.Loop() {
			r, err := retryablehttp.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/orders/ord-1", nil)
			if err != nil {
				b.Fatal(err)
			}
			resp, err := rc.Do(r)
			if err != nil {
				b.Fatal(err)
			}
			var got order
			err = jsonv2.UnmarshalRead(io.LimitReader(resp.Body, 64<<20), &got)
			closeErr := drainAndClose(resp.Body, 4096)
			if err != nil || closeErr != nil || resp.StatusCode != http.StatusOK || got != want {
				b.Fatalf("status=%d got=%+v decode=%v close=%v", resp.StatusCode, got, err, closeErr)
			}
		}
	})

	b.Run("requests", func(b *testing.B) {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		defer tr.CloseIdleConnections()
		hc := &http.Client{Transport: tr}
		ctx := b.Context()
		b.ReportAllocs()
		b.SetBytes(int64(len(orderJSON)))
		for b.Loop() {
			var got order
			err := requests.URL(server.URL).Client(hc).Path("/orders/ord-1").ToJSON(&got).Fetch(ctx)
			if err != nil || got != want {
				b.Fatalf("got=%+v err=%v", got, err)
			}
		}
	})

	b.Run("nethttp", func(b *testing.B) {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		defer tr.CloseIdleConnections()
		hc := &http.Client{Transport: tr}
		ctx := b.Context()
		b.ReportAllocs()
		b.SetBytes(int64(len(orderJSON)))
		for b.Loop() {
			r, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/orders/ord-1", nil)
			if err != nil {
				b.Fatal(err)
			}
			resp, err := hc.Do(r)
			if err != nil {
				b.Fatal(err)
			}
			var got order
			err = jsonv2.UnmarshalRead(io.LimitReader(resp.Body, 64<<20), &got)
			closeErr := drainAndClose(resp.Body, 4096)
			if err != nil || closeErr != nil || resp.StatusCode != http.StatusOK || got != want {
				b.Fatalf("status=%d got=%+v decode=%v close=%v", resp.StatusCode, got, err, closeErr)
			}
		}
	})
}

func BenchmarkCompetitorsRetry503Failover(b *testing.B) {
	const endpoint = "http://memory.example.com"
	want := order{ID: "ord-1", Status: "paid", TotalCents: 4200}

	b.Run("defgo", func(b *testing.B) {
		var calls atomic.Int64
		rt := newRetry503MockRT(&calls, orderJSON)
		client := defgo.NewClient(
			defgo.WithEndpoints(endpoint),
			defgo.WithTransport(rt),
			defgo.WithRetry(defgo.RetryOptions{
				MaxRetries: 2,
				BaseDelay:  time.Nanosecond,
				MaxDelay:   time.Nanosecond,
				Jitter:     -1,
				Budget:     &defgo.RetryBudgetOptions{Disabled: true},
			}),
		)
		op := defgo.GET[struct{}, order]("/orders/ord-1")
		ctx := b.Context()
		var iters int64
		b.ReportAllocs()
		b.SetBytes(int64(len(orderJSON)))
		for b.Loop() {
			iters++
			got, err := op.Do(ctx, client, struct{}{})
			if err != nil || got != want {
				b.Fatalf("got=%+v err=%v", got, err)
			}
		}
		if calls.Load() != 2*iters {
			b.Fatalf("calls=%d, want %d", calls.Load(), 2*iters)
		}
	})

	b.Run("resty", func(b *testing.B) {
		var calls atomic.Int64
		rt := newRetry503MockRT(&calls, orderJSON)
		client := resty.New().
			SetBaseURL(endpoint).
			SetTransport(rt).
			SetDisableWarn(true).
			SetRetryCount(2).
			SetRetryWaitTime(time.Nanosecond).
			SetRetryMaxWaitTime(time.Nanosecond).
			AddRetryCondition(func(r *resty.Response, err error) bool {
				return err != nil || (r != nil && r.StatusCode() == http.StatusServiceUnavailable)
			})
		ctx := b.Context()
		var iters int64
		b.ReportAllocs()
		b.SetBytes(int64(len(orderJSON)))
		for b.Loop() {
			iters++
			var got order
			resp, err := client.R().SetContext(ctx).SetResult(&got).Get("/orders/ord-1")
			if err != nil || resp.StatusCode() != http.StatusOK || got != want {
				b.Fatalf("status=%v got=%+v err=%v", resp.StatusCode(), got, err)
			}
		}
		if calls.Load() != 2*iters {
			b.Fatalf("calls=%d, want %d", calls.Load(), 2*iters)
		}
	})

	b.Run("req", func(b *testing.B) {
		var calls atomic.Int64
		rt := newRetry503MockRT(&calls, orderJSON)
		client := req.C().
			SetBaseURL(endpoint).
			SetCommonRetryCount(2).
			SetCommonRetryFixedInterval(time.Nanosecond).
			AddCommonRetryCondition(func(r *req.Response, err error) bool {
				return err != nil || (r != nil && r.StatusCode == http.StatusServiceUnavailable)
			})
		client.GetClient().Transport = rt
		ctx := b.Context()
		var iters int64
		b.ReportAllocs()
		b.SetBytes(int64(len(orderJSON)))
		for b.Loop() {
			iters++
			var got order
			resp, err := client.R().SetContext(ctx).SetSuccessResult(&got).Get("/orders/ord-1")
			if err != nil || resp.StatusCode != http.StatusOK || got != want {
				b.Fatalf("status=%v got=%+v err=%v", resp.StatusCode, got, err)
			}
		}
		if calls.Load() != 2*iters {
			b.Fatalf("calls=%d, want %d", calls.Load(), 2*iters)
		}
	})

	b.Run("retryablehttp", func(b *testing.B) {
		var calls atomic.Int64
		rt := newRetry503MockRT(&calls, orderJSON)
		rc := retryablehttp.NewClient()
		rc.Logger = nil
		rc.RetryMax = 2
		rc.RetryWaitMin = time.Nanosecond
		rc.RetryWaitMax = time.Nanosecond
		rc.HTTPClient = &http.Client{Transport: rt}
		ctx := b.Context()
		var iters int64
		b.ReportAllocs()
		b.SetBytes(int64(len(orderJSON)))
		for b.Loop() {
			iters++
			r, err := retryablehttp.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/orders/ord-1", nil)
			if err != nil {
				b.Fatal(err)
			}
			resp, err := rc.Do(r)
			if err != nil {
				b.Fatal(err)
			}
			var got order
			err = jsonv2.UnmarshalRead(io.LimitReader(resp.Body, 64<<20), &got)
			closeErr := drainAndClose(resp.Body, 4096)
			if err != nil || closeErr != nil || resp.StatusCode != http.StatusOK || got != want {
				b.Fatalf("status=%d got=%+v decode=%v close=%v", resp.StatusCode, got, err, closeErr)
			}
		}
		if calls.Load() != 2*iters {
			b.Fatalf("calls=%d, want %d", calls.Load(), 2*iters)
		}
	})
}

func TestCompetitorsHTTPSanity(t *testing.T) {
	defer defgotest.AssertNoGoroutineLeaks(t)
	ctx := t.Context()
	want := order{ID: "ord-1", Status: "paid", TotalCents: 4200}
	const endpoint = "http://memory.example.com"
	rt := newJSONResponseRT(orderJSON)

	t.Run("in_memory_get_json", func(t *testing.T) {
		var got order
		var err error

		got, err = defgo.GET[struct{}, order]("/orders/ord-1").Do(ctx, defgo.NewClient(defgo.WithEndpoints(endpoint), defgo.WithTransport(rt)), struct{}{})
		if err != nil || got != want {
			t.Fatalf("defgo: got=%+v err=%v", got, err)
		}

		got = order{}
		resp, err := resty.New().SetBaseURL(endpoint).SetTransport(rt).SetDisableWarn(true).R().SetContext(ctx).SetResult(&got).Get("/orders/ord-1")
		if err != nil || resp.StatusCode() != http.StatusOK || got != want {
			t.Fatalf("resty: status=%v got=%+v err=%v", resp.StatusCode(), got, err)
		}

		got = order{}
		reqClient := req.C().SetBaseURL(endpoint)
		reqClient.GetClient().Transport = rt
		reqResp, err := reqClient.R().SetContext(ctx).SetSuccessResult(&got).Get("/orders/ord-1")
		if err != nil || reqResp.StatusCode != http.StatusOK || got != want {
			t.Fatalf("req: status=%v got=%+v err=%v", reqResp.StatusCode, got, err)
		}

		got = order{}
		rc := retryablehttp.NewClient()
		rc.Logger = nil
		rc.RetryMax = 0
		rc.HTTPClient = &http.Client{Transport: rt}
		rhReq, err := retryablehttp.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/orders/ord-1", nil)
		if err != nil {
			t.Fatal(err)
		}
		rhResp, err := rc.Do(rhReq)
		if err != nil {
			t.Fatal(err)
		}
		if err := jsonv2.UnmarshalRead(rhResp.Body, &got); err != nil || drainAndClose(rhResp.Body, 4096) != nil || got != want {
			t.Fatalf("retryablehttp: got=%+v err=%v", got, err)
		}

		got = order{}
		if err := requests.URL(endpoint).Client(&http.Client{Transport: rt}).Path("/orders/ord-1").ToJSON(&got).Fetch(ctx); err != nil || got != want {
			t.Fatalf("requests: got=%+v err=%v", got, err)
		}
	})

	t.Run("bound_post_json", func(t *testing.T) {
		payload := boundPostPayload{SKU: "sku-9", Quantity: 2, Note: "rush"}
		check := func(name string, got order, p, q, h string, err error) {
			t.Helper()
			if err != nil || got != want || p != "/orders/ord-1" || q != "dry_run=true" || h != "acme" {
				t.Fatalf("%s: got=%+v err=%v path=%q query=%q tenant=%q", name, got, err, p, q, h)
			}
		}

		var p, q, h string
		vrt := newVerifiedBoundPostRT(orderJSON, &p, &q, &h)

		got, err := defgo.POST[boundPostIn, order]("/orders/{id}").Do(ctx, defgo.NewClient(defgo.WithEndpoints(endpoint), defgo.WithTransport(vrt)), boundPostIn{ID: "ord-1", DryRun: true, Tenant: "acme", Body: payload})
		check("defgo", got, p, q, h, err)

		got = order{}
		_, err = resty.New().SetBaseURL(endpoint).SetTransport(vrt).SetDisableWarn(true).R().SetContext(ctx).SetPathParam("id", "ord-1").SetQueryParam("dry_run", "true").SetHeader("X-Tenant", "acme").SetBody(payload).SetResult(&got).Post("/orders/{id}")
		check("resty", got, p, q, h, err)

		got = order{}
		rcReq := req.C().SetBaseURL(endpoint)
		rcReq.GetClient().Transport = vrt
		_, err = rcReq.R().SetContext(ctx).SetPathParam("id", "ord-1").SetQueryParam("dry_run", "true").SetHeader("X-Tenant", "acme").SetBodyJsonMarshal(payload).SetSuccessResult(&got).Post("/orders/{id}")
		check("req", got, p, q, h, err)

		got = order{}
		err = requests.URL(endpoint).Client(&http.Client{Transport: vrt}).Pathf("/orders/%s", "ord-1").Param("dry_run", "true").Header("X-Tenant", "acme").BodyJSON(&payload).ToJSON(&got).Fetch(ctx)
		check("requests", got, p, q, h, err)
	})

	t.Run("retry_503_failover", func(t *testing.T) {
		var calls atomic.Int64
		srt := newRetry503MockRT(&calls, orderJSON)

		got, err := defgo.GET[struct{}, order]("/orders/ord-1").Do(ctx, defgo.NewClient(
			defgo.WithEndpoints(endpoint),
			defgo.WithTransport(srt),
			defgo.WithRetry(defgo.RetryOptions{
				MaxRetries: 2,
				BaseDelay:  time.Nanosecond,
				MaxDelay:   time.Nanosecond,
				Jitter:     -1,
				Budget:     &defgo.RetryBudgetOptions{Disabled: true},
			}),
		), struct{}{})
		if err != nil || got != want || calls.Load() != 2 {
			t.Fatalf("defgo retry: got=%+v err=%v calls=%d", got, err, calls.Load())
		}

		calls.Store(0)
		got = order{}
		resp, err := resty.New().
			SetBaseURL(endpoint).
			SetTransport(srt).
			SetDisableWarn(true).
			SetRetryCount(2).
			SetRetryWaitTime(time.Nanosecond).
			SetRetryMaxWaitTime(time.Nanosecond).
			AddRetryCondition(func(r *resty.Response, err error) bool {
				return err != nil || (r != nil && r.StatusCode() == http.StatusServiceUnavailable)
			}).
			R().SetContext(ctx).SetResult(&got).Get("/orders/ord-1")
		if err != nil || resp.StatusCode() != http.StatusOK || got != want || calls.Load() != 2 {
			t.Fatalf("resty retry: got=%+v err=%v calls=%d", got, err, calls.Load())
		}

		calls.Store(0)
		got = order{}
		rcReq := req.C().
			SetBaseURL(endpoint).
			SetCommonRetryCount(2).
			SetCommonRetryFixedInterval(time.Nanosecond).
			AddCommonRetryCondition(func(r *req.Response, err error) bool {
				return err != nil || (r != nil && r.StatusCode == http.StatusServiceUnavailable)
			})
		rcReq.GetClient().Transport = srt
		rResp, err := rcReq.R().SetContext(ctx).SetSuccessResult(&got).Get("/orders/ord-1")
		if err != nil || rResp.StatusCode != http.StatusOK || got != want || calls.Load() != 2 {
			t.Fatalf("req retry: got=%+v err=%v calls=%d", got, err, calls.Load())
		}

		calls.Store(0)
		got = order{}
		rc := retryablehttp.NewClient()
		rc.Logger = nil
		rc.RetryMax = 2
		rc.RetryWaitMin = time.Nanosecond
		rc.RetryWaitMax = time.Nanosecond
		rc.HTTPClient = &http.Client{Transport: srt}
		rhReq, err := retryablehttp.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/orders/ord-1", nil)
		if err != nil {
			t.Fatal(err)
		}
		rhResp, err := rc.Do(rhReq)
		if err != nil {
			t.Fatal(err)
		}
		if err := jsonv2.UnmarshalRead(rhResp.Body, &got); err != nil || drainAndClose(rhResp.Body, 4096) != nil || got != want || calls.Load() != 2 {
			t.Fatalf("retryablehttp: got=%+v err=%v calls=%d", got, err, calls.Load())
		}
	})
}
