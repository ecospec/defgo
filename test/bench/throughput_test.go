package bench

import (
	jsonv2 "encoding/json/v2"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ecospec/defgo"
)

const orderJSON = `{"id":"ord-1","status":"paid","total_cents":4200}`

type order struct {
	ID         string `json:"id"`
	Status     string `json:"status"`
	TotalCents int    `json:"total_cents"`
}

func BenchmarkKeepAliveThroughput(b *testing.B) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, orderJSON)
	}))
	defer server.Close()
	transport := http.DefaultTransport.(*http.Transport).Clone()
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport}
	benchmarkStreamingJSONv2(b, server.URL, transport, "nethttp_RawJSONv2", client.Do)
}

func BenchmarkInMemoryStreamingJSONv2(b *testing.B) {
	transport := defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}},
			Body: io.NopCloser(strings.NewReader(orderJSON)), ContentLength: int64(len(orderJSON)), Request: req,
		}, nil
	})
	benchmarkStreamingJSONv2(b, "http://memory.example.com", transport, "raw_RoundTripperJSONv2", transport.RoundTrip)
}

func drainAndClose(r io.ReadCloser, limit int64) error {
	if r == nil {
		return nil
	}
	_, err := io.Copy(io.Discard, io.LimitReader(r, limit))
	if closeErr := r.Close(); err == nil {
		err = closeErr
	}
	return err
}

func benchmarkStreamingJSONv2(b *testing.B, endpoint string, transport http.RoundTripper, rawName string, rawDo func(*http.Request) (*http.Response, error)) {
	b.Helper()
	want := order{ID: "ord-1", Status: "paid", TotalCents: 4200}
	b.Run("defgo_DirectStreamingJSONv2", func(b *testing.B) {
		client := defgo.NewClient(defgo.WithEndpoints(endpoint), defgo.WithTransport(transport))
		op := defgo.GET[struct{}, order]("/orders/ord-1")
		ctx := b.Context()
		b.ReportAllocs()
		b.SetBytes(int64(len(orderJSON)))
		for b.Loop() {
			got, err := op.Do(ctx, client, struct{}{})
			if err != nil || got != want {
				b.Fatalf("order=%+v, error=%v", got, err)
			}
		}
	})
	b.Run(rawName, func(b *testing.B) {
		ctx := b.Context()
		b.ReportAllocs()
		b.SetBytes(int64(len(orderJSON)))
		for b.Loop() {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/orders/ord-1", nil)
			if err != nil {
				b.Fatal(err)
			}
			response, err := rawDo(req)
			if err != nil {
				if response != nil {
					_ = drainAndClose(response.Body, 4096)
				}
				b.Fatal(err)
			}
			var got order
			err = jsonv2.UnmarshalRead(io.LimitReader(response.Body, 64<<20), &got)
			closeErr := drainAndClose(response.Body, 4096)
			if err != nil || closeErr != nil || response.StatusCode != http.StatusOK || got != want {
				b.Fatalf("status=%d, order=%+v, decode=%v, close=%v", response.StatusCode, got, err, closeErr)
			}
		}
	})
}
