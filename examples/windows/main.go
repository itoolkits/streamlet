package main

import (
	"context"
	"fmt"
	"log"
	"time"

	streamlet "github.com/itoolkits/streamlet"
)

func main() {
	records := []streamlet.Record{
		streamlet.DataAt("sensor-a", 3, time.Unix(1, 0)),
		streamlet.DataAt("sensor-a", 7, time.Unix(2, 0)),
		streamlet.DataAt("sensor-a", 5, time.Unix(7, 0)),
		streamlet.Watermark(time.Unix(12, 0)),
	}

	runWindow("tumbling-sum", streamlet.NewTumblingWindow("tumbling-sum", 10*time.Second, 0, func(ctx context.Context, state streamlet.WindowState) (streamlet.Record, error) {
		sum := 0
		for _, record := range state.Records {
			sum += record.Value.(int)
		}
		return streamlet.DataAt(state.Key, sum, state.End), nil
	}), records)

	runWindow("sliding-count", streamlet.CountWindow("sliding-count", 10*time.Second, 5*time.Second, 0), records)
	runWindow("sliding-sum-int", streamlet.SumIntWindow("sliding-sum-int", 10*time.Second, 5*time.Second, 0), records)
}

func runWindow(name string, processor streamlet.Processor, records []streamlet.Record) {
	fmt.Println("--", name)
	for _, record := range records {
		if err := processor.Process(context.Background(), record, func(out streamlet.Record) error {
			if out.Kind == streamlet.KindData {
				fmt.Printf("window end=%s key=%s value=%v\n", out.Timestamp.Format(time.RFC3339), out.Key, out.Value)
			}
			return nil
		}); err != nil {
			log.Fatal(err)
		}
	}
}
