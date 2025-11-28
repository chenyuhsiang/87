package main

import (
	"fmt"
	"net"
	"os"
	"strings"
	"time"
)

const (
	// **!!! 替換成您的 Broker IP 地址 (如: 172.24.11.57) !!!**
	SERVER_HOST = "localhost"
	SERVER_PORT = "8080"
	SERVER_TYPE = "tcp"
)

func main() {
	if len(os.Args) < 3 {
		fmt.Println("Usage: go run client_pub.go <topic_name> \"<message_payload>\"")
		os.Exit(1)
	}
	topic := os.Args[1]
	message := strings.Join(os.Args[2:], " ")
	role := "PUBLISHER"

	// Establish connection
	conn, err := net.Dial(SERVER_TYPE, SERVER_HOST+":"+SERVER_PORT)
	if err != nil {
		fmt.Println("Error connecting to broker:", err.Error())
		os.Exit(1)
	}
	// Defer close for unexpected errors, but the main logic is to close explicitly.
	defer conn.Close()

	// Format the PUBLISH command: PUBLISH <topic> <message>
	publishCmd := fmt.Sprintf("PUBLISH %s %s\n", topic, message)

	fmt.Printf("Connected as %s. Publishing to topic %s with message: '%s'\n", role, topic, message)

	// Send the PUBLISH command
	_, err = conn.Write([]byte(publishCmd))
	if err != nil {
		fmt.Println("Error sending PUBLISH:", err.Error())
		return
	}

	// Publisher typically waits for ACK or simply closes after sending.
	// We wait briefly for the broker to send the ACK (not strictly required by spec, but good for log).
	time.Sleep(200 * time.Millisecond)

	// Each publisher sends a message and disconnects.
	fmt.Printf("Message sent. %s disconnecting now.\n", role)
}
