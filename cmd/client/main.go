package main

import (
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/client"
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

	timeout := flag.Duration("timeout", 5*time.Second, "request timeout")

	flag.Parse()

	if err := run(*address, *message, *timeout); err != nil {
		log.Fatal(err)
	}
}

func run(address, message string, timeout time.Duration) error {
	qlClient, err := client.Dial(
		address,
		timeout,
	)
	if err != nil {
		return err
	}

	defer qlClient.Close()

	fmt.Println("Connected to Quoriloom broker")

	fmt.Println("QLP handshake completed successfully")

	if err := qlClient.Ping(); err != nil {
		return fmt.Errorf("ping broker: %w", err)
	}

	fmt.Println("PING -> PONG")

	response, err := qlClient.Echo(
		[]byte(message),
	)
	if err != nil {
		return fmt.Errorf("echo request: %w", err)
	}

	fmt.Printf("Sent: %s\n", message)
	fmt.Printf("Received: %s\n", string(response))

	if err := qlClient.Disconnect(); err != nil {
		return fmt.Errorf("disconnect: %w", err)
	}

	fmt.Println("Disconnected from Quoriloom broker")

	return nil
}
