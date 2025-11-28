package main

import (
	"bufio"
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
	if len(os.Args) < 2 {
		fmt.Println("Usage: go run client_sub.go <topic_name>")
		os.Exit(1)
	}
	topic := os.Args[1]
	role := "SUBSCRIBER"

	// Establish connection
	conn, err := net.Dial(SERVER_TYPE, SERVER_HOST+":"+SERVER_PORT)
	if err != nil {
		fmt.Println("Error connecting to broker:", err.Error())
		os.Exit(1)
	}
	// The connection will be closed by the broker or manually on 'goodbye'

	fmt.Printf("Connected as %s. Subscribing to topic: %s\n", role, topic)

	// Send initial SUBSCRIBE request
	subscribeCmd := fmt.Sprintf("SUBSCRIBE %s\n", topic)
	_, err = conn.Write([]byte(subscribeCmd))
	if err != nil {
		fmt.Println("Error sending SUBSCRIBE:", err.Error())
		conn.Close()
		os.Exit(1)
	}

	// Goroutine to read broker replies/messages asynchronously
	go func() {
		serverReader := bufio.NewReader(conn)
		for {
			// Read broker reply/message (blocking call)
			message, err := serverReader.ReadString('\n')
			if err != nil {
				// Server closed the connection or error occurred
				fmt.Printf("\n--- %s Disconnected (Broker Error: %v) ---\n", role, err)
				os.Exit(0) // Exit the process
				return
			}
			// The subscriber will print on the screen each message received. [cite: 18]
			fmt.Print("-> Broker: " + message)
		}
	}()

	// Keep the main goroutine alive until CTRL-C or 'goodbye' is typed
	fmt.Println("\nWaiting for messages... Press CTRL-C to kill the process. ")
	fmt.Println("You can also type 'goodbye' to disconnect gracefully.")

	reader := bufio.NewReader(os.Stdin)
	for {
		fmt.Print("> ")
		input, _ := reader.ReadString('\n')
		input = strings.TrimSpace(input)

		if strings.ToUpper(input) == "GOODBYE" {
			conn.Write([]byte("GOODBYE\n"))
			time.Sleep(500 * time.Millisecond) // Give broker time to confirm/close
			conn.Close()
			return
		}
		// Ignore other manual inputs to keep it simple for the demo
	}
}
