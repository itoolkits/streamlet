package main

import (
	"context"
	"fmt"
	"log"

	streamlet "github.com/itoolkits/streamlet"
)

func main() {
	builder := streamlet.NewBuilder("routing")
	input := streamlet.FromSlice[int](builder, "numbers", []int{1, 2, 3, 4, 5}, func(v int) string {
		if v%2 == 0 {
			return "even"
		}
		return "odd"
	})

	// Divider attaches explicit route targets to each data record.
	routed := input.Divider("divide", func(record streamlet.Record) []string {
		if record.Key == "even" {
			return []string{"even-sink"}
		}
		return []string{"odd-sink"}
	})
	routed.Direct().Sink("even-sink", printSink("even"))
	routed.Direct().Sink("odd-sink", printSink("odd"))

	// Broadcast sends every record to every downstream target.
	broadcast := streamlet.FromSlice[string](builder, "events", []string{"created", "paid"}, func(v string) string { return v }).Broadcast()
	broadcast.Sink("audit-a", printSink("audit-a"))
	broadcast.Sink("audit-b", printSink("audit-b"))

	// Merge is the builder-level union helper.
	left := streamlet.FromSlice[string](builder, "left", []string{"L1"}, func(v string) string { return "left" })
	right := streamlet.FromSlice[string](builder, "right", []string{"R1"}, func(v string) string { return "right" })
	streamlet.Merge("union", left, right).Sink("union-print", printSink("union"))

	if err := builder.Runtime().Run(context.Background()); err != nil {
		log.Fatal(err)
	}
}

func printSink(label string) streamlet.Sink {
	return streamlet.NewSink(label, func(ctx context.Context, record streamlet.Record) error {
		fmt.Printf("%s: key=%s value=%v\n", label, record.Key, record.Value)
		return nil
	})
}
