package main

import (
	"bufio"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
)

const (
	SERVER_HOST = "0.0.0.0"
	SERVER_PORT = "8080"
	SERVER_TYPE = "tcp"
)

// Message struct is used to pass data between Goroutines via channel
type Message struct {
	conn net.Conn // The connection that sent the message
	text string   // The raw message content from client
}

// Global state for the broker
var (
	// TopicSubscribers stores the subscription map (hash table):
	// TopicName (string) -> List of Subscriber Connections ([]net.Conn) [cite: 13, 14]
	TopicSubscribers = make(map[string][]net.Conn)

	// Mutex to protect concurrent access to TopicSubscribers from multiple goroutines
	subscribersMutex sync.RWMutex

	// A map to track if a connection is still active and registered as a subscriber
	// (Important for cleanup)
	ActiveSubscribers = make(map[net.Conn]bool)
)

// cleanupSubscription removes a connection from all topic lists and the active map
func cleanupSubscription(conn net.Conn) {
	subscribersMutex.Lock()
	defer subscribersMutex.Unlock()

	// 1. Remove from the ActiveSubscribers map
	delete(ActiveSubscribers, conn)

	// 2. Remove from all TopicSubscribers lists
	for topic, connList := range TopicSubscribers {
		newList := []net.Conn{}
		for _, c := range connList {
			// Keep connections that are NOT the one being cleaned up
			if c != conn {
				newList = append(newList, c)
			}
		}

		if len(newList) == 0 {
			// If the list is empty, remove the topic key from the map
			delete(TopicSubscribers, topic)
		} else {
			TopicSubscribers[topic] = newList
		}
	}
	fmt.Printf("[APP] Cleaned up subscription for %s.\n", conn.RemoteAddr().String())
}

// forwardMessage handles the fan-out logic in a concurrent manner
// The broker will forward the message to each relevant subscriber. [cite: 16]
func forwardMessage(topic string, payload string, subscribers []net.Conn) {
	// Format the message as it should be printed by the subscriber [cite: 18]
	messageToSend := fmt.Sprintf("MESSAGE [%s]: %s\n", topic, payload)

	// We need a fresh check inside the loop because the subscription list we received
	// may contain already closed connections.

	for _, subConn := range subscribers {
		// Use Read Lock to check if the connection is active
		subscribersMutex.RLock()
		if !ActiveSubscribers[subConn] {
			subscribersMutex.RUnlock()
			continue
		}
		subscribersMutex.RUnlock()

		// Send the message
		_, err := subConn.Write([]byte(messageToSend))
		if err != nil {
			// Error usually means the client disconnected without a 'goodbye'.
			fmt.Printf("[APP] Error forwarding to subscriber %s: %v. Triggering cleanup.\n", subConn.RemoteAddr().String(), err)
			// Cleanup is called outside the loop's RLock to avoid deadlock
			// This cleanup will acquire a Write Lock (Mutex)
			go cleanupSubscription(subConn)
		} else {
			fmt.Printf("[APP] Forwarded message on topic %s to subscriber %s\n", topic, subConn.RemoteAddr().String())
		}
	}
}

// appLogic Goroutine: Executes server application logic (Broker logic)
func appLogic(inputChan <-chan Message) {
	fmt.Println("Application Logic Goroutine (Broker Handler) Started.")

	for msg := range inputChan {
		clientAddr := msg.conn.RemoteAddr().String()
		fullCommand := strings.TrimSpace(msg.text)

		// Split the command: [COMMAND, TOPIC, PAYLOAD...]
		// PUBLISH packet header includes both control packet type and topic name.
		// The packet payload includes the message to be sent. [cite: 11]
		// SUBSCRIBE packet can have no payload. [cite: 12]
		parts := strings.SplitN(fullCommand, " ", 3)

		if len(parts) == 0 {
			continue
		}

		command := strings.ToUpper(parts[0])

		// --- 1. HANDLE DISCONNECT/CLEANUP COMMANDS ---
		if command == "GOODBYE" || command == "DISCONNECT" {
			// Execute connection closing logic
			if command == "GOODBYE" {
				// Send confirmation only if it was a voluntary 'goodbye' from the client
				msg.conn.Write([]byte("Server received 'goodbye'. Closing connection.\n"))
			}

			// Clean up subscriber lists and active map for this connection
			cleanupSubscription(msg.conn)
			msg.conn.Close() // Close the connection
			continue
		}

		if len(parts) < 2 {
			fmt.Printf("[APP] Received invalid command from %s: %s\n", clientAddr, fullCommand)
			msg.conn.Write([]byte("Error: Missing Topic or Message.\n"))
			continue
		}

		topic := parts[1]

		// --- 2. HANDLE CONTROL PACKETS ---
		switch command {

		case "SUBSCRIBE": // Control packets: SUBSCRIBE [cite: 10]
			// The broker will take the topic information from each SUBSCRIBE packet
			// and add the topic to a hash table. [cite: 13]

			subscribersMutex.Lock()

			// 1. Add connection to the TopicSubscribers hash table
			TopicSubscribers[topic] = append(TopicSubscribers[topic], msg.conn)

			// 2. Mark as active subscriber
			ActiveSubscribers[msg.conn] = true
			fmt.Printf("[APP] %s subscribed to topic: %s\n", clientAddr, topic)

			subscribersMutex.Unlock()

			msg.conn.Write([]byte(fmt.Sprintf("SUBSCRIBE ACK: Topic %s successful. Waiting for messages...\n", topic)))

		case "PUBLISH": // Control packets: PUBLISH [cite: 10]

			if len(parts) < 3 {
				fmt.Printf("[APP] PUBLISH from %s on %s missing payload.\n", clientAddr, topic)
				msg.conn.Write([]byte("Error: PUBLISH requires Topic and Message Payload.\n"))
				break
			}

			payload := parts[2]
			fmt.Printf("[APP] Received PUBLISH from %s on topic %s with message: %s\n", clientAddr, topic, payload)

			// The broker will take the topic information from each PUBLISH packet
			// and look up the constructed hash table, to find all subscribers that have subscribed to the topic. [cite: 15]
			subscribersMutex.RLock()
			subscribers := TopicSubscribers[topic]
			subscribersMutex.RUnlock()

			// Forward the message to relevant subscribers in a background goroutine
			go forwardMessage(topic, payload, subscribers)

			// Each publisher sends a message and disconnects.
			fmt.Printf("[APP] Publisher %s finished. Closing connection.\n", clientAddr)
			msg.conn.Write([]byte(fmt.Sprintf("PUBLISH ACK: Message '%s' received and dispatched.\n", payload)))

			// Close the publisher connection
			msg.conn.Close()

		default:
			response := fmt.Sprintf("Error: Unknown command %s. Use SUBSCRIBE <topic> or PUBLISH <topic> <message>\n", command)
			msg.conn.Write([]byte(response))
		}
	}
}

// handleConnection (Proxy/I/O Handler) handles I/O for a single client connection
func handleConnection(conn net.Conn, inputChan chan<- Message, wg *sync.WaitGroup) {
	defer wg.Done()
	clientAddr := conn.RemoteAddr().String()
	fmt.Printf("[PROXY] New client connected: %s\n", clientAddr)

	reader := bufio.NewReader(conn)

	for {
		message, err := reader.ReadString('\n')
		if err != nil {
			// Connection closed by client (e.g., publisher or subscriber) or error.
			inputChan <- Message{conn: conn, text: "DISCONNECT"}
			fmt.Printf("[PROXY] Client %s disconnected (Error: %v)\n", clientAddr, err)

			// The connection must be closed explicitly here if appLogic hasn't done it
			// (e.g. if the client just closed the socket without sending 'goodbye').
			conn.Close()
			return
		}

		inputChan <- Message{conn: conn, text: message}

		// Optimization: If a PUBLISH message is detected, we can terminate the I/O
		// handler early because the broker will close the publisher's connection.
		if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(message)), "PUBLISH") {
			return
		}
	}
}

// proxy Goroutine (Acceptor)
func proxy(listener net.Listener, inputChan chan<- Message) {
	fmt.Println("Proxy Goroutine (Acceptor/IO Handler) Started.")
	var wg sync.WaitGroup

	for {
		conn, err := listener.Accept()
		if err != nil {
			fmt.Println("Error accepting: ", err.Error())
			return
		}
		wg.Add(1)
		go handleConnection(conn, inputChan, &wg)
	}
}

func main() {
	fmt.Println("Starting " + SERVER_TYPE + " broker on " + SERVER_HOST + ":" + SERVER_PORT)

	listener, err := net.Listen(SERVER_TYPE, SERVER_HOST+":"+SERVER_PORT)
	if err != nil {
		fmt.Println("Error listening:", err.Error())
		os.Exit(1)
	}
	defer listener.Close()

	// 1. Create a Channel
	messageChannel := make(chan Message)

	// 2. Start the Application Logic Processor (Handler)
	go appLogic(messageChannel)

	// 3. Start the Proxy/I/O Handler (Acceptor/Dispatcher)
	proxy(listener, messageChannel)
}
