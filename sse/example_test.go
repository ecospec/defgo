package sse_test

import (
	"context"
	"fmt"

	"github.com/ecospec/defgo/defgotest"
	"github.com/ecospec/defgo/sse"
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
	op := sse.POST[DeployInput, DeployEvent]("/deploys", sse.WithMeta(map[string]any{"name": "deploy"}), sse.WithEvents(events))
	client := defgotest.NewClient(defgotest.SSEResponse(
		defgotest.SSEFrame{Event: "progress", Data: `{"percent":50}`},
		defgotest.SSEFrame{Event: "done", Data: "deployed"},
	))
	stream, err := op.Open(context.Background(), client, DeployInput{Service: "orders"})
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

func ExampleGET() {
	client := defgotest.NewClient(defgotest.SSEResponse(defgotest.SSEFrame{Data: "client transport"}))
	type FeedIn struct {
		Topic string `query:"topic"`
	}
	mux := sse.NewEventMux[string]().OnText("", func(text string) string { return text })
	op := sse.GET[FeedIn, string]("/feed", sse.WithMeta(map[string]any{"name": "feed"}), sse.WithEvents(mux))
	for _, options := range [][]sse.OpenOption{
		nil,
		{sse.WithTransport(defgotest.SSEResponse(defgotest.SSEFrame{Data: "per-call transport"}))},
	} {
		stream, err := op.Open(context.Background(), client, FeedIn{Topic: "orders"}, options...)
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
