package middleware_test

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"

	"github.com/defjs/defgo"
	"github.com/defjs/defgo/defgotest"
	"github.com/defjs/defgo/middleware"
)

func ExampleSlogOperation() {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	client := defgotest.NewClient(defgotest.TextResponse(200, "ok"),
		defgo.WithInterceptors(middleware.SlogOperation(logger)))
	op := defgo.GET0[string, string]("feed", defgo.QuerySpec0[string, string]{
		Path: "/feed", Meta: map[string]any{"token": "private-token", "team": "orders"},
	})
	out, err := op.Do(context.Background(), client)
	if err != nil {
		panic(err)
	}
	var record struct {
		Message   string            `json:"msg"`
		Operation string            `json:"operation"`
		Meta      map[string]string `json:"meta"`
	}
	if err := jsonv2.Unmarshal(logs.Bytes(), &record); err != nil {
		panic(err)
	}
	fmt.Println(out, record.Message, record.Operation)
	fmt.Println("metadata:", record.Meta["token"], record.Meta["team"])
	fmt.Println("secret absent:", !strings.Contains(logs.String(), "private-token"))
	// Output:
	// ok defgo.operation feed
	// metadata: REDACTED orders
	// secret absent: true
}

func ExampleHTTPTraceInterceptor() {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	transport := defgotest.NewMockTransport(defgotest.TextResponse(200, "ok"))
	client := transport.NewClient(defgo.WithInterceptors(middleware.HTTPTraceInterceptor(logger)))
	op := defgo.GET0[string, string]("feed", defgo.QuerySpec0[string, string]{
		Path: "/feed", Builder: func() (defgo.QueryPlacement, error) {
			return defgo.QueryPlacement{
				Query:   url.Values{"token": {"private-token"}, "page": {"2"}},
				Headers: http.Header{"Authorization": {"Bearer private-header"}},
			}, nil
		},
	})
	if _, err := op.Do(context.Background(), client); err != nil {
		panic(err)
	}
	var record struct {
		Message string            `json:"msg"`
		URL     string            `json:"url"`
		Headers map[string]string `json:"headers"`
	}
	if err := jsonv2.Unmarshal(logs.Bytes(), &record); err != nil {
		panic(err)
	}
	fmt.Println(record.Message)
	fmt.Println(record.URL)
	fmt.Println("Authorization:", record.Headers["Authorization"])
	wire, _ := transport.Last()
	fmt.Println("wire credentials preserved:", wire.Query.Get("token") == "private-token" && wire.Headers.Get("Authorization") == "Bearer private-header")
	fmt.Println("secrets absent:", !strings.Contains(logs.String(), "private-"))
	// Output:
	// defgo.http.attempt
	// https://test.defgo.local/feed?page=2&token=REDACTED
	// Authorization: REDACTED
	// wire credentials preserved: true
	// secrets absent: true
}
