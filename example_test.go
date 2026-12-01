package defgo_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"time"

	"github.com/defjs/defgo"
	"github.com/defjs/defgo/balancer"
	"github.com/defjs/defgo/defgotest"
)

type Order struct {
	ID string `json:"id"`
}

type OrderError struct {
	Message string `json:"message"`
}

func ExampleGET() {
	op := defgo.GET("getOrder", defgo.QuerySpec[string, Order, OrderError]{
		Path: "/orders/:id",
		Builder: func(id string) (defgo.QueryPlacement, error) {
			return defgo.QueryPlacement{Path: map[string]string{"id": id}}, nil
		},
	})
	client := defgotest.NewClient(defgotest.JSONResponse(http.StatusOK, Order{ID: "42"}))
	order, err := op.Do(context.Background(), client, "42")
	if err != nil {
		panic(err)
	}
	fmt.Println(order.ID)
	// Output: 42
}

func ExamplePOST() {
	type UpdateOrder struct {
		Name    defgo.Patch[string] `json:"name,omitzero"`
		Note    defgo.Patch[string] `json:"note,omitzero"`
		Label   defgo.Patch[string] `json:"label,omitzero"`
		Contact *string             `json:"contact,omitzero"`
	}
	op := defgo.POST("updateOrder", defgo.BodySpec[UpdateOrder, Order, OrderError]{
		Path: "/orders/42",
		Builder: func(in UpdateOrder) (defgo.BodyPlacement, error) {
			return defgo.BodyPlacement{Body: in}, nil
		},
	})
	transport := defgotest.NewMockTransport(defgotest.JSONResponse(http.StatusOK, Order{ID: "42"}))
	client := defgotest.NewClient(transport)
	_, err := op.Do(context.Background(), client, UpdateOrder{
		Name:    defgo.PatchValue("updated"),
		Note:    defgo.PatchNull[string](),
		Label:   defgo.PatchOmit[string](),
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
	// {"name":"updated","note":null,"contact":"ops@example.com"}
}

func ExampleRequest_AsStatusError() {
	op := defgo.GET("getOrder", defgo.QuerySpec[string, Order, OrderError]{
		Path: "/orders/:id",
		Builder: func(id string) (defgo.QueryPlacement, error) {
			return defgo.QueryPlacement{Path: map[string]string{"id": id}}, nil
		},
	})
	client := defgotest.NewClient(defgotest.JSONResponse(http.StatusNotFound, OrderError{Message: "order not found"}))
	_, err := op.Do(context.Background(), client, "missing")
	fault, ok := op.AsStatusError(err) // *defgo.StatusFault[OrderError]
	if !ok {
		panic(fmt.Sprintf("expected a status fault, got %v", err))
	}
	fmt.Println(fault.Status, fault.Data.Message)
	fmt.Println(defgo.CodeOf(err))
	// Output:
	// 404 order not found
	// HTTP_STATUS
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
				// Force the first failure in this demo; normal P2C needs no health override.
				IsHealthy: func(endpoint string) bool { return endpoint == unhealthy.URL || failures.Load() > 0 },
			},
		})),
		defgo.WithRetry(defgo.RetryOptions{MaxRetries: 1, BaseDelay: time.Millisecond, Jitter: -1}),
	)
	op := defgo.GET("getOrder", defgo.QuerySpec[string, Order, OrderError]{
		Path: "/orders/:id",
		Builder: func(id string) (defgo.QueryPlacement, error) {
			return defgo.QueryPlacement{Path: map[string]string{"id": id}}, nil
		},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var meta defgo.ResponseMeta
	order, err := op.Do(ctx, client, "42", defgo.WithResponseMeta(&meta))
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

func ExampleClient_With() {
	transport := defgotest.NewMockTransport(defgotest.TextResponse(http.StatusOK, "ok"))
	base := defgotest.NewClient(transport, defgo.WithHeaders(http.Header{"X-Tenant": {"base"}}))
	derived := base.With(defgo.WithHeaders(http.Header{"X-Tenant": {"team"}}))
	op := defgo.GET0[string, defgo.NoBody]("health", defgo.QuerySpec0[string, defgo.NoBody]{Path: "/health"})
	for _, client := range []*defgo.Client{base, derived, base} {
		out, err := op.Do(context.Background(), client)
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

func ExampleWithAdapter() {
	transport := defgotest.TextResponse(http.StatusOK, "adapter response")
	client := defgotest.NewClient(defgotest.TextResponse(http.StatusOK, "default response"),
		defgo.WithAdapter[http.RoundTripper](transport))
	// Adapters are registered by their contract type and selected explicitly.
	adapter, ok := defgo.AdapterOf[http.RoundTripper](client)
	if !ok {
		panic("HTTP adapter missing")
	}
	op := defgo.GET0[string, defgo.NoBody]("health", defgo.QuerySpec0[string, defgo.NoBody]{Path: "/health"})
	out, err := op.Do(context.Background(), client, defgo.WithCallTransport(adapter))
	if err != nil {
		panic(err)
	}
	fmt.Println(out)
	// Output: adapter response
}

func ExampleBind() {
	transport := defgotest.NewMockTransport(defgotest.JSONResponse(http.StatusOK, Order{ID: "42"}))
	client := defgotest.NewClient(transport)
	op := defgo.GET("getOrder", defgo.QuerySpec[string, Order, OrderError]{
		Path: "/orders/{id}",
		Builder: func(id string) (defgo.QueryPlacement, error) {
			return defgo.QueryPlacement{Path: map[string]string{"id": id}}, nil
		},
	})
	getOrder := defgo.Bind(client, op, defgo.WithCallHeaders(http.Header{"X-View": {"summary"}}))
	order, err := getOrder(context.Background(), "42", defgo.WithCallHeaders(http.Header{"X-View": {"detail"}}))
	if err != nil {
		panic(err)
	}
	req, ok := transport.Last()
	if !ok {
		panic("request was not recorded")
	}
	fmt.Println(order.ID, req.Path, req.Headers.Get("X-View"))
	// Output: 42 /orders/42 detail
}

func ExampleWithCallTransport() {
	client := defgotest.NewClient(defgotest.TextResponse(http.StatusOK, "default"))
	alternate := defgotest.TextResponse(http.StatusOK, "alternate")
	op := defgo.GET0[string, defgo.NoBody]("health", defgo.QuerySpec0[string, defgo.NoBody]{Path: "/health"})
	out, err := op.Do(context.Background(), client, defgo.WithCallTransport(alternate))
	if err != nil {
		panic(err)
	}
	fmt.Println(out)
	out, err = op.Do(context.Background(), client)
	if err != nil {
		panic(err)
	}
	fmt.Println(out)
	// Output:
	// alternate
	// default
}
