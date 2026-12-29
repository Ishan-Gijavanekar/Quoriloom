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
	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

func main() {
	if err := run(); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}

func run() error {
	action := flag.String("action", "describe", "create, describe, publish, offsets, read, batch, consume, or dlq")
	address := flag.String("address", "127.0.0.1:7331", "broker address")
	topic := flag.String("topic", "orders", "topic name")
	count := flag.Uint("count", 3, "partition count for create")
	id := flag.Int64("partition", -1, "partition ID; -1 only for auto publish")
	key := flag.String("key", "", "publish routing key")
	body := flag.String("message", "", "message body")
	offset := flag.Uint64("offset", 0, "read/batch/DLQ starting offset")
	limit := flag.Uint("limit", 10, "batch record limit")
	mode := flag.String("mode", "ack", "consume: ack, nack, commit, abandon")
	flag.Parse()

	if *id < -1 || *id >= int64(protocol.AutoPartition) ||
		*count == 0 || uint64(*count) > math.MaxUint32 ||
		*limit == 0 || *limit > uint(protocol.MaxBatchCount) {
		return fmt.Errorf("invalid partition, count or limit")
	}
	if *id == -1 && *action != "publish" && *action != "create" && *action != "describe" {
		return fmt.Errorf("specify -partition for this action")
	}

	p := uint32(*id)
	c, err := client.Dial(*address, 5*time.Second)
	if err != nil {
		return err
	}
	defer c.Close()

	switch *action {
	case "create":
		if err := c.CreatePartitionedTopic(*topic, uint32(*count)); err != nil {
			return err
		}
		fmt.Printf("created topic=%s partitions=%d\n", *topic, *count)
	case "describe":
		n, err := c.DescribeTopic(*topic)
		if err != nil {
			return err
		}
		fmt.Printf("topic=%s partitions=%d\n", *topic, n)
	case "publish":
		receipt, err := c.PublishPartitioned(*topic, p, protocol.MessageData{
			Key: []byte(*key), Body: []byte(*body),
		})
		if err != nil {
			return err
		}
		fmt.Printf("partition=%d offset=%d id=%x\n",
			receipt.Partition, receipt.Receipt.Sequence, receipt.Receipt.ID)
	case "offsets":
		offsets, err := c.PartitionOffsets(*topic, p)
		if err != nil {
			return err
		}
		fmt.Printf("partition=%d start=%d end=%d committed=%d pending=%d\n",
			p, offsets.Start, offsets.End, offsets.Cursor, offsets.End-offsets.Cursor)
	case "read":
		m, err := c.ReadPartitionAt(*topic, p, *offset)
		if err != nil {
			return err
		}
		printMessage(p, m)
	case "batch":
		messages, err := c.ReadBatch(protocol.BatchRequest{
			Partition: p, Topic: *topic, Offset: *offset, Limit: uint16(*limit),
		})
		if err != nil {
			return err
		}
		next := *offset
		for _, m := range messages {
			printMessage(p, m)
			next = m.Receipt.Sequence + 1
		}
		fmt.Printf("count=%d next=%d\n", len(messages), next)
	case "consume":
		return consume(c, *topic, p, *mode)
	case "dlq":
		info, err := c.PartitionDLQNext(*topic, p, *offset)
		if err != nil {
			return err
		}
		if info == nil {
			fmt.Println("No dead letters")
			return nil
		}
		fmt.Printf("partition=%d offset=%d attempts=%d transfer=%x reason=%q\n",
			p, info.Offset, info.Attempts, info.TransferID, info.Reason)
		m, err := c.PartitionDLQRead(*topic, p, info.Offset)
		if err != nil {
			return err
		}
		printMessage(p, m)
	default:
		return fmt.Errorf("unknown action %q", *action)
	}
	return nil
}

func printMessage(id uint32, m *protocol.Message) {
	fmt.Printf("partition=%d offset=%d id=%x body_base64=%s\n",
		id, m.Receipt.Sequence, m.Receipt.ID, base64.StdEncoding.EncodeToString(m.Data.Body))
}

func consume(c *client.Client, topic string, id uint32, mode string) error {
	if mode != "ack" && mode != "nack" && mode != "commit" && mode != "abandon" {
		return fmt.Errorf("invalid consume mode %q", mode)
	}
	d, err := c.ReceivePartition(topic, id)
	if err != nil {
		return err
	}
	if d == nil {
		fmt.Println("No eligible delivery")
		return nil
	}

	printMessage(id, d.Message)
	fmt.Printf("attempt=%d\n", d.Lease.Attempt)
	switch mode {
	case "ack":
		err = c.AckPartition(d.Ref)
	case "nack":
		err = c.NackPartition(d.Ref, "demonstration processing failure")
	case "commit":
		_, err = c.CommitOffset(protocol.CommitRequest{
			Partition: id,
			Topic:     topic,
			Next:      d.Ref.Ref.Offset + 1,
			Token:     d.Ref.Ref.Token,
		})
	case "abandon":
		fmt.Println("Closing connection without acknowledgement")
		return nil
	}
	if err != nil {
		return err
	}
	fmt.Printf("%s accepted\n", mode)
	return nil
}
