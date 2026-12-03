package middleware_test

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"
	"log/slog"
	"strings"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/defgotest"
	"github.com/ecospec/defgo/middleware"
)

func ExampleSlog() {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	client := defgotest.NewClient(defgotest.TextResponse(200, "ok"),
		defgo.WithMiddleware(middleware.Slog(logger)))
	op := defgo.GET[struct{}, string]("/feed",
		defgo.WithMeta(map[string]any{"name": "feed", "token": "private-token", "team": "orders"}),
	)
	out, err := op.Do(context.Background(), client, struct{}{})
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

func ExampleHTTPTrace() {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	transport := defgotest.NewMockTransport(defgotest.TextResponse(200, "ok"))
	client := transport.NewClient(defgo.WithAttemptMiddleware(middleware.HTTPTrace(logger)))
	type feedIn struct {
		Token string `query:"token"`
		Page  int    `query:"page"`
		Auth  string `header:"Authorization"`
	}
	op := defgo.GET[feedIn, string]("/feed", defgo.WithMeta(map[string]any{"name": "feed"}))
	if _, err := op.Do(context.Background(), client, feedIn{
		Token: "private-token",
		Page:  2,
		Auth:  "Bearer private-header",
	}); err != nil {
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
