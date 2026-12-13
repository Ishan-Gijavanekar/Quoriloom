package main

import (
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"time"
)

func main() {
	address := flag.String(
		"address",
		"127.0.0.1:7331",
		"broker address",
	)

	message := flag.String(
		"message",
		"Hello from Quoriloom client!",
		"message to send",
	)

	flag.Parse()

	if err := run(*address, *message); err != nil {
		log.Fatal(err)
	}
}

func run(address, message string) error {
	conn, err := net.DialTimeout(
		"tcp",
		address,
		5*time.Second,
	)
	if err != nil {
		return fmt.Errorf("connect to broker: %w", err)
	}
	defer conn.Close()

	if err := conn.SetDeadline(
		time.Now().Add(5 * time.Second),
	); err != nil {
		return err
	}

	fmt.Println("Connected to Quoriloom broker")

	if _, err := io.WriteString(conn, message); err != nil {
		return fmt.Errorf("send message: %w", err)
	}

	fmt.Printf("Sent: %s\n", message)

	buffer := make([]byte, len(message))

	if _, err := io.ReadFull(conn, buffer); err != nil {
		return fmt.Errorf("read response: %w", err)
	}

	fmt.Printf("Received: %s\n", string(buffer))

	return nil
}
