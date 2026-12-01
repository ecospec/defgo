package sse_test

import (
	"context"
	"fmt"
	"net/url"

	"github.com/defjs/defgo"
	"github.com/defjs/defgo/defgotest"
	"github.com/defjs/defgo/sse"
)

func ExamplePOST() {
	type DeployInput struct {
		Service string `json:"service"`
	}
	type Progress struct {
		Percent int `json:"percent"`
	}
	type DeployEvent struct {
		Message string
	}
	events := sse.NewEventMux[DeployEvent]().
		OnJSON("progress", func(p Progress) DeployEvent {
			return DeployEvent{Message: fmt.Sprintf("progress: %d%%", p.Percent)}
		}).
		OnText("done", func(text string) DeployEvent {
			return DeployEvent{Message: text}
		})
	op := sse.POST("deploy", sse.BodySpec[DeployInput, DeployEvent, defgo.NoBody]{
		Path:   "/deploys",
		Events: events,
		Builder: func(in DeployInput) (defgo.BodyPlacement, error) {
			return defgo.BodyPlacement{Body: in}, nil
		},
	})
	client := defgotest.NewClient(defgotest.SSEResponse(
		defgotest.SSEFrame{Event: "progress", Data: `{"percent":50}`},
		defgotest.SSEFrame{Event: "done", Data: "deployed"},
	))
	ctx := context.Background()
	in := DeployInput{Service: "orders"}
	stream, err := op.Open(ctx, client, in)
	if err != nil {
		panic(err)
	}
	defer stream.Close()
	for ev, err := range stream.Events() {
		if err != nil {
			panic(err)
		}
		fmt.Println(ev.Message)
	}
	// Output:
	// progress: 50%
	// deployed
}

func ExampleWithClientTransport() {
	client := defgotest.NewClient(nil, sse.WithClientTransport(
		defgotest.SSEResponse(defgotest.SSEFrame{Data: "client transport"})))
	op := sse.GET("feed", sse.QuerySpec[string, string, defgo.NoBody]{
		Path: "/feed", Events: sse.NewEventMux[string]().OnText("", func(text string) string { return text }),
		Builder: func(topic string) (defgo.QueryPlacement, error) {
			return defgo.QueryPlacement{Query: url.Values{"topic": {topic}}}, nil
		},
	})
	feed := sse.Bind(client, op)
	for _, options := range [][]sse.OpenOption{
		nil,
		{sse.WithTransport(defgotest.SSEResponse(defgotest.SSEFrame{Data: "per-call transport"}))},
	} {
		stream, err := feed(context.Background(), "orders", options...)
		if err != nil {
			panic(err)
		}
		for event, err := range stream.Events() {
			if err != nil {
				panic(err)
			}
			fmt.Println(event)
		}
		if err := stream.Close(); err != nil {
			panic(err)
		}
	}
	// Output:
	// client transport
	// per-call transport
}
