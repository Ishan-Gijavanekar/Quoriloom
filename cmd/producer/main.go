package main

import (
	"encoding/base64"
	"errors"
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/client"
	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	address := flag.String("address", "127.0.0.1:7331", "broker address")
	name := flag.String("topic", "orders", "topic name")
	binaryText := flag.String("base64", "", "base64 encoded binary body (overides message)")
	text := flag.String("message", "order-created", "message text")
	key := flag.String("key", "", "message key")
	flag.Parse()

	body := []byte(*text)
	if *binaryText != "" {
		var err error
		body, err = base64.StdEncoding.DecodeString(*binaryText)
		if err != nil {
			return err
		}
	}
	c, err := client.Dial(*address, 5*time.Second)
	if err != nil {
		return nil
	}
	defer c.Close()

	if err := c.CreateTopic(*name); err != nil {
		var remote *protocol.RemoteError
		if !errors.As(err, &remote) || remote.Code != protocol.CodeTopicExsists {
			return err
		}
	}
	receipt, err := c.Publish(*name, protocol.MessageData{
		Key:  []byte(*key),
		Body: body,
	})
	if err != nil {
		return err
	}
	fmt.Printf("Published topic= %s id= %s sequence= %d\n", *name, receipt.ID, receipt.Sequence)
	return c.Disconnect()
}
