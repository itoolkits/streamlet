package main

import (
	"context"
	"fmt"
	"log"

	streamlet "github.com/itoolkits/streamlet"
)

type user struct {
	ID   string
	Name string
}

type order struct {
	ID     string
	UserID string
	Total  int
}

func main() {
	records := []streamlet.Record{
		streamlet.WithJoinSide(streamlet.Data("u1", user{ID: "u1", Name: "Alice"}), streamlet.JoinLeftSide),
		streamlet.WithJoinSide(streamlet.Data("u2", user{ID: "u2", Name: "Bob"}), streamlet.JoinLeftSide),
		streamlet.WithJoinSide(streamlet.Data("u1", order{ID: "o1", UserID: "u1", Total: 40}), streamlet.JoinRightSide),
		streamlet.WithJoinSide(streamlet.Data("u2", order{ID: "o2", UserID: "u2", Total: 25}), streamlet.JoinRightSide),
	}

	join := streamlet.JoinLatest[user, order, string]("join-latest", func(ctx context.Context, key string, left user, right order) (string, error) {
		return fmt.Sprintf("%s placed %s for $%d", left.Name, right.ID, right.Total), nil
	})
	if err := runProcessor(records, join); err != nil {
		log.Fatal(err)
	}

	customSides := streamlet.JoinLatestSides[user, order, string]("custom-sides", "profile", "purchase", func(ctx context.Context, key string, left user, right order) (string, error) {
		return fmt.Sprintf("custom sides: %s -> %s", left.Name, right.ID), nil
	})
	customRecords := []streamlet.Record{
		streamlet.WithJoinSide(streamlet.Data("u1", user{ID: "u1", Name: "Alice"}), "profile"),
		streamlet.WithJoinSide(streamlet.Data("u1", order{ID: "o3", UserID: "u1", Total: 99}), "purchase"),
	}
	if err := runProcessor(customRecords, customSides); err != nil {
		log.Fatal(err)
	}
}

func runProcessor(records []streamlet.Record, processor streamlet.Processor) error {
	for _, record := range records {
		if err := processor.Process(context.Background(), record, func(out streamlet.Record) error {
			fmt.Printf("%s: %v\n", processor.Name(), out.Value)
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}
