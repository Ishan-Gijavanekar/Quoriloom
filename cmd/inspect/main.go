package main

import (
	"encoding/base64"
	"flag"
	"fmt"

	"log"
	"time"

	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/client"
)

func main() {
	address := flag.String("address", "127.0.0.1:7331", "broker address")
	topic := flag.String("topic", "orders", "topic")
	read := flag.Bool("read", false, "read a retained offset without advancing cursor")
	offset := flag.Uint64("offset", 0, "offset to read")
	flag.Parse()
	c, err := client.Dial(*address, 5*time.Second)
	if err != nil {
		log.Fatal(err)
	}

	defer c.Close()
	o, err := c.Offsets(*topic)
	if err != nil {
		log.Fatal(err)
	}

	fmt.Printf(
		"topic=%s start=%d end=%d cursor=%d pending=%d\n",
		*topic,
		o.Start,
		o.End,
		o.Cursor,
		o.End-o.Cursor,
	)
	if *read {
		m, err := c.ReadAt(*topic, *offset)
		if err != nil {
			log.Fatal(err)
		}

		fmt.Printf(
			"id=%x offset=%d body_base64=%s\n",
			m.Receipt.ID,
			m.Receipt.Sequence,
			base64.StdEncoding.EncodeToString(m.Data.Body),
		)
	}
}
