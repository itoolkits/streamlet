package main

import (
	"context"
	"fmt"
	"log"

	streamlet "github.com/itoolkits/streamlet"
)

type purchase struct {
	User   string
	Amount int
}

func main() {
	builder := streamlet.NewBuilder("basic-operators")
	purchases := []purchase{
		{User: "alice", Amount: 12},
		{User: "bob", Amount: 3},
		{User: "alice", Amount: 8},
		{User: "carol", Amount: 20},
	}

	stream := streamlet.FromSlice[purchase](builder, "purchases", purchases, func(p purchase) string { return p.User })
	stream = streamlet.Map(stream, "add-tax", func(ctx context.Context, p purchase) (purchase, error) {
		p.Amount += 1
		return p, nil
	})
	stream = streamlet.Filter(stream, "large-only", func(ctx context.Context, p purchase) (bool, error) {
		return p.Amount >= 10, nil
	})
	stream.KeyBy("by-user", func(p purchase) string { return p.User }).Stream().
		Reduce("sum-by-user", purchase{}, func(current, next purchase) purchase {
			if current.User == "" {
				current.User = next.User
			}
			current.Amount += next.Amount
			return current
		}).
		Sink("print", streamlet.NewSink("print", func(ctx context.Context, record streamlet.Record) error {
			fmt.Printf("%s => %+v\n", record.Key, record.Value)
			return nil
		}))

	if err := builder.Runtime().Run(context.Background()); err != nil {
		log.Fatal(err)
	}
}
