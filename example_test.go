package defgo_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"time"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/balancer"
	"github.com/ecospec/defgo/defgotest"
)

type Order struct {
	ID string `json:"id"`
}

type OrderError struct {
	Message string `json:"message"`
}

func ExampleGET() {
	type GetOrderIn struct {
		ID string `path:"id"`
	}
	op := defgo.GET[GetOrderIn, Order]("/orders/{id}", defgo.WithMeta(map[string]any{"name": "getOrder"}))
	client := defgotest.NewClient(defgotest.JSONResponse(http.StatusOK, Order{ID: "42"}))
	order, err := op.Do(context.Background(), client, GetOrderIn{ID: "42"})
	if err != nil {
		panic(err)
	}
	fmt.Println(order.ID)
	// Output: 42
}

func ExamplePOST() {
	type UpdateOrder struct {
		Name    *string `json:"name,omitzero"`
		Note    *string `json:"note,omitzero"`
		Label   *string `json:"label,omitzero"`
		Contact *string `json:"contact,omitzero"`
	}
	op := defgo.POST[UpdateOrder, Order]("/orders/42")
	transport := defgotest.NewMockTransport(defgotest.JSONResponse(http.StatusOK, Order{ID: "42"}))
	client := defgotest.NewClient(transport)
	_, err := op.Do(context.Background(), client, UpdateOrder{
		Name:    new("updated"),
		Label:   new(""),
		Contact: new("ops@example.com"),
	})
	if err != nil {
		panic(err)
	}
	req, ok := transport.Last()
	if !ok {
		panic("request was not recorded")
	}
	fmt.Println(req.Method, req.Path)
	fmt.Println(string(req.Body))
	// Output:
	// POST /orders/42
	// {"name":"updated","label":"","contact":"ops@example.com"}
}

func ExampleHTTPError_DecodeJSON() {
	type GetOrderIn struct {
		ID string `path:"id"`
	}
	op := defgo.GET[GetOrderIn, Order]("/orders/{id}", defgo.WithMeta(map[string]any{"name": "getOrder"}))
	client := defgotest.NewClient(defgotest.JSONResponse(http.StatusNotFound, OrderError{Message: "order not found"}))
	_, err := op.Do(context.Background(), client, GetOrderIn{ID: "missing"})
	httpErr, ok := errors.AsType[*defgo.HTTPError](err)
	if !ok {
		panic(fmt.Sprintf("expected *defgo.HTTPError, got %v", err))
	}
	var apiErr OrderError
	if err := httpErr.DecodeJSON(&apiErr); err != nil {
		panic(err)
	}
	fmt.Println(httpErr.StatusCode, apiErr.Message)
	// Output:
	// 404 order not found
}

func ExampleNewClient_failover() {
	var failures atomic.Int32
	unhealthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		failures.Add(1)
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	defer unhealthy.Close()
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"id":"42"}`)
	}))
	defer healthy.Close()

	client := defgo.NewClient(
		defgo.WithEndpoints(unhealthy.URL, healthy.URL),
		defgo.WithBalancer(balancer.NewP2C(&balancer.P2COptions{
			Outlier: &balancer.OutlierOptions{
				ConsecutiveFailures: 1,
				BaseEjectionTime:    time.Minute,
				IsHealthy:           func(endpoint string) bool { return endpoint == unhealthy.URL || failures.Load() > 0 },
			},
		})),
		defgo.WithRetry(defgo.RetryOptions{MaxRetries: 1, BaseDelay: time.Millisecond, Jitter: -1}),
	)
	type GetOrderIn struct {
		ID string `path:"id"`
	}
	op := defgo.GET[GetOrderIn, Order]("/orders/{id}", defgo.WithMeta(map[string]any{"name": "getOrder"}))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var meta defgo.ResponseMeta
	order, err := op.Do(ctx, client, GetOrderIn{ID: "42"}, defgo.WithResponseMeta(&meta))
	if err != nil {
		panic(err)
	}
	fmt.Println(order.ID, "attempts:", meta.Attempt)
	fmt.Println("failed requests:", failures.Load())
	fmt.Println("healthy endpoint:", meta.Endpoint == healthy.URL)
	// Output:
	// 42 attempts: 2
	// failed requests: 1
	// healthy endpoint: true
}

func ExampleWithEndpointMembers() {
	client := defgo.NewClient(
		defgo.WithEndpointMembers(
			balancer.EndpointMember{URL: "https://primary.example", Weight: 2},
			balancer.EndpointMember{URL: "https://secondary.example", Weight: 1},
		),
		defgo.WithBalancer(balancer.NewRoundRobin()),
		defgo.WithTransport(defgotest.TextResponse(http.StatusOK, "ok")),
	)
	op := defgo.GET[struct{}, string]("/health")
	for range 3 {
		var meta defgo.ResponseMeta
		if _, err := op.Do(context.Background(), client, struct{}{}, defgo.WithResponseMeta(&meta)); err != nil {
			panic(err)
		}
		fmt.Println(meta.Endpoint)
	}
	// Output:
	// https://primary.example
	// https://secondary.example
	// https://primary.example
}

func ExampleClient_With() {
	transport := defgotest.NewMockTransport(defgotest.TextResponse(http.StatusOK, "ok"))
	base := defgotest.NewClient(transport, defgo.WithHeaders(http.Header{"X-Tenant": {"base"}}))
	derived := base.With(defgo.WithHeaders(http.Header{"X-Tenant": {"team"}}))
	op := defgo.GET[struct{}, string]("/health")
	for _, client := range []*defgo.Client{base, derived, base} {
		out, err := op.Do(context.Background(), client, struct{}{})
		if err != nil {
			panic(err)
		}
		req, ok := transport.Last()
		if !ok {
			panic("request was not recorded")
		}
		fmt.Println(req.Headers.Get("X-Tenant"), out)
	}
	// Output:
	// base ok
	// team ok
	// base ok
}

func ExampleWithCallTransport() {
	client := defgotest.NewClient(defgotest.TextResponse(http.StatusOK, "default"))
	alternate := defgotest.TextResponse(http.StatusOK, "alternate")
	op := defgo.GET[struct{}, string]("/health")
	out, err := op.Do(context.Background(), client, struct{}{}, defgo.WithCallTransport(alternate))
	if err != nil {
		panic(err)
	}
	fmt.Println(out)
	out, err = op.Do(context.Background(), client, struct{}{})
	if err != nil {
		panic(err)
	}
	fmt.Println(out)
	// Output:
	// alternate
	// default
}
