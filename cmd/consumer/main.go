package main

import (
	"encoding/base64"
	"flag"
	"fmt"
	"time"

	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/client"
)

func main() {

}

func run() error {
	address := flag.String("address", "127.0.0.1:7331", "broker address")
	name := flag.String("topic", "orders", "topic name")
	flag.Parse()

	c, err := client.Dial(*address, 5*time.Second)
	if err != nil {
		return nil
	}
	defer c.Close()

	m, err := c.Fetch(*name)
	if err != nil {
		return nil
	}
	if m == nil {
		fmt.Println("Queue is empty")
	} else {
		fmt.Printf("Received topic=%s id= %s, sequence= %d, body_base64=%s, body_queued=%q \n",
			*name, m.Receipt.ID, m.Receipt.Sequence, base64.StdEncoding.EncodeToString(m.Data.Body), m.Data.Body)
	}
	return c.Disconnect()
}
