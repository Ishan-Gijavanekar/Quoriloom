package main

import (
	"encoding/base64"
	"flag"
	"fmt"
	"log"
	"math"
	"os"
	"time"

	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/client"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
		os.Exit(1)
	}
}

func run() error {
	address := flag.String("address", "127.0.0.1:7331", "broker address")
	topic := flag.String("topic", "orders", "source topic")
	start := flag.Uint64("start", 0, "First source offset to inspect")
	limit := flag.Int("limit", 20, "maximum entries to list")
	body := flag.Bool("body", false, "include original body in Base64")
	flag.Parse()

	if *limit < 1 || *limit > 1000 {
		return fmt.Errorf("limit must be within 1...1000")
	}

	c, err := client.Dial(*address, 5*time.Second)
	if err != nil {
		return err
	}
	defer c.Close()

	offset := *start
	for i := 0; i < *limit; i++ {
		info, err := c.DLQNext(*topic, offset)
		if err != nil {
			return err
		}
		if info == nil {
			return nil
		}
		fmt.Printf("topic=%s offset=%d id=%x transfer=%x attempts=%d failed_at=%s reason=%s\n",
			*topic, info.Offset, info.MessageID, info.TransferID, info.Attempts,
			time.Unix(0, info.FailedNS).UTC().Format(time.RFC3339Nano), info.Reason)

		if *body {
			m, err := c.DLQRead(*topic, info.Offset)
			if err != nil {
				return err
			}
			fmt.Println("body_base64=" + base64.StdEncoding.EncodeToString(m.Data.Body))
		}
		if info.Offset == math.MaxUint64 {
			return nil
		}
		offset = info.Offset + 1
	}
	return nil
}
