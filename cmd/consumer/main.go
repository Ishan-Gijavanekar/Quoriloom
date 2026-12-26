package main

import (
	"encoding/base64"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/client"
)

func main() {
	if err := run(); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}

func run() error {
	address := flag.String("address", "127.0.0.1:7331", "broker address")
	topic := flag.String("topic", "orders", "topuc name")
	mode := flag.String("mode", "ack", "ack, nack or abandon")
	flag.Parse()

	if *mode != "ack" && *mode != "nack" && *mode != "abandon" {
		return fmt.Errorf("invalid mode")
	}

	c, err := client.Dial(*address, 5*time.Second)
	if err != nil {
		return err
	}
	defer c.Close()

	d, err := c.Recceive(*topic)
	if err != nil {
		return err
	}
	if d == nil {
		fmt.Println("No eligible delivary")
		return nil
	}

	fmt.Printf("offset=%d attempt=%d body_base64=%s\n", d.Lease.Offset, d.Lease.Attempt, base64.StdEncoding.EncodeToString(d.Message.Data.Body))

	switch *mode {
	case "ack":
		err = c.Ack(d.Ref)
	case "nack":
		err = c.Nack(d.Ref, "demonstartion processing failure")
	case "abandon":
		fmt.Println("Closing without ACK; broker schedules redelivary")
		return nil
	}
	if err != nil {
		return err
	}
	fmt.Printf("%s accepted\n", *mode)
	return nil
}
