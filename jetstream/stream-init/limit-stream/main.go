package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func main() {
	nc, err := nats.Connect(
		"nats://localhost:4222, nats://localhost:4223, nats://localhost:4224",
		nats.Name("Jetstream-1"),
	)
	if err != nil {
		log.Println("Error connecting to NATS server:", err)
		return
	}
	defer nc.Drain()

	// Create JetStream context
	// Its through this context that we can manage streams and consumers
	// nc is the core NATS connection, while js is the JetStream specific context
	// that provides the higher level JetStream API functionality
	// js, err := nc.JetStream()
	// if err != nil {
	// 	log.Println("Error creating JetStream context:", err)
	// 	return
	// }

	js, err := jetstream.New(nc)
	if err != nil {
		log.Println("Error creating JetStream context:", err)
		return
	}

	streamConfig := jetstream.StreamConfig{
		Name:      "LIMIT_ORDERS",
		Subjects:  []string{"orders.*"},
		Storage:   jetstream.FileStorage,
		Retention: jetstream.LimitsPolicy,
		MaxMsgs:   1000,
		MaxAge:    time.Hour,
		Discard:   jetstream.DiscardOld,
	}

	stream, err := js.CreateStream(context.Background(), streamConfig)
	if err != nil {
		log.Println(err)
		return
	}

	fmt.Println("Stream created:")
	fmt.Printf("Name: %s\n", stream.CachedInfo().Config.Name)
	fmt.Printf("Subjects: %v\n", stream.CachedInfo().Config.Subjects)
}
