package ws

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

type CommandRequest struct {
    Command string  `json:"command"`
    A       float64 `json:"a"`
    B       float64 `json:"b"`
}
type CommandResponse struct {
    Result  float64 `json:"result"`
    Command string  `json:"command"`
    Error   string  `json:"error,omitempty"`
}

// Heartbeat and timeout settings
const (
	writeWait  = 5 * time.Second     // max time to complete a write
	pongWait   = 30 * time.Second    // if we don't get a pong in 30s, time out
	pingPeriod = (pongWait * 9) / 10 // send pings at ~90% of pongWait (e.g., 27s)
)

var allowedOrigins = []string{
	"http://localhost:4000",
}

var messageCounter uint64 = 0

func originAllowed(origin string) bool {
	if origin == "" {
		return false
	}
	for _, o := range allowedOrigins {
		if o == origin {
			return true
		}
	}
	return false
}

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		origin := r.Header.Get("Origin")
		allowed := originAllowed(origin)
		if !allowed {
			log.Printf("blocked cross-origin websocket from: Origin = %q Path=%s", origin, r.URL.Path)
		}
		return allowed
	},
	Error: func(w http.ResponseWriter, r *http.Request, status int, reason error) {
		http.Error(w, "Origin not allowed", http.StatusForbidden)
	},
}

func HandleWebSocket(w http.ResponseWriter, r *http.Request) {
	// verify the request method is GET
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// upgrade the HTTP connection to a WebSocket connection
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("[ERROR] WebSocket upgrade failed from %s: %v", r.RemoteAddr, err)
		return
	}
	defer conn.Close()

	// Limit message size
	conn.SetReadLimit(1024 * 4)

	// PING / PONG SETUP to detect dead connections
	// Idle timeout window starts now: must receive a pong within pongWait
	_ = conn.SetReadDeadline(time.Now().Add(pongWait))

	// On each pong, extend the read deadline again
	conn.SetPongHandler(func(appData string) error {
		_ = conn.SetReadDeadline(time.Now().Add(pongWait))
		log.Printf("[PONG] Received pong from %s (data=%q)", r.RemoteAddr, appData)
		return nil
	})

	// Start a goroutine that sends pings every pingPeriod (e.g., 27s)
	done := make(chan struct{})
	ticker := time.NewTicker(pingPeriod)
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				// Send a ping; if this fails, the read loop will notice soon
				_ = conn.SetWriteDeadline(time.Now().Add(writeWait))
				if err := conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(writeWait)); err != nil {
					log.Printf("[ERROR] Ping write failed to %s: %v", r.RemoteAddr, err)
					return
				}
				log.Printf("[PING] Sent ping to %s", r.RemoteAddr)
			case <-done:
				return
			}
		}
	}()


	// ---------------------- Read loop ----------------------
	for {
		msgType, payload, err := conn.ReadMessage()
		if err != nil {
			// This error will be:
			//  - a timeout (no pong in time), or
			//  - a normal close, or
			//  - some other read error

			// Try to send a graceful close so the client can see 1000 instead of 1006
			_ = conn.SetWriteDeadline(time.Now().Add(writeWait))
			_ = conn.WriteControl(
				websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseNormalClosure, "idle timeout"),
				time.Now().Add(writeWait),
			)
			break
		}

		// We successfully read a message; normal traffic also keeps the connection alive.
		// Note: the pong handler also updates the read deadline on pongs.

		log.Printf("[RECEIVED] Message from %s, type=%d, size=%d bytes", r.RemoteAddr, msgType, len(payload))

		// Echo back text messages
		if msgType == websocket.TextMessage {
			_ = conn.SetWriteDeadline(time.Now().Add(writeWait))

			// ------------ PART 3: Message Counting ----------------
			atomic.AddUint64(&messageCounter, 1)

			// ------------ PART 1: Uppercase Echo ----------------
			if strings.HasPrefix(string(payload), "UPPER:") {
				trimmedPayload := strings.TrimPrefix(string(payload), "UPPER:")
				payload = []byte(strings.ToUpper(trimmedPayload))
			}

			// ------------ PART 2: Reverse Echo ----------------
			if strings.HasPrefix(string(payload), "REVERSE:") {
				trimmedPayload := strings.TrimPrefix(string(payload), "REVERSE:")
				reversed := reverseString(trimmedPayload)
				payload = []byte(reversed)
			}

			// ------------ PART 4: Command Processing ----------------
			if len(payload) > 0 && payload[0] == '{' {
				result, err := processCommand(payload)
				if err != nil {
					log.Printf("[ERROR] Command processing failed from %s: %v", r.RemoteAddr, err)
					payload = fmt.Appendf(nil, "error processing command: %v", err)
				 } else {
					payload = result
				 }
			}
			
			payload = fmt.Appendf(nil, "[Msg #%d] %s", atomic.LoadUint64(&messageCounter), payload)
			if err := conn.WriteMessage(websocket.TextMessage, payload); err != nil {
				log.Printf("[ERROR] Write failed to %s: %v", r.RemoteAddr, err)
				break
			}
		}
	}

	// Stop the ping goroutine
	close(done)

	log.Printf("[DISCONNECTED] Connection closed from %s (total messages: %d)", r.RemoteAddr, atomic.LoadUint64(&messageCounter))
}

func reverseString(s string) string {
	runes := []rune(s)
	for i, j := 0, len(runes)-1; i < j; i, j = i+1, j-1 {
		runes[i], runes[j] = runes[j], runes[i]
	}
	return string(runes)
}

func processCommand(payload []byte) ([]byte, error) {
    var req CommandRequest
    // Unmarshal JSON
	if err := json.Unmarshal(payload, &req); err != nil {
			return nil, fmt.Errorf("invalid JSON: %w", err)
		}

	// Create CommandResponse with result
	var resp CommandResponse
	resp.Command = req.Command

    // Switch on req.Command for "add", "subtract", "multiply", "divide"
	switch req.Command {
	case "add":
		resp.Result = req.A + req.B
	case "subtract":
		resp.Result = req.A - req.B
	case "multiply":
		resp.Result = req.A * req.B
	case "divide":
		if req.B == 0 {
			resp.Error = "division by zero"
		} else {
			resp.Result = req.A / req.B
		}
	default:
		resp.Error = "unknown command"
	}

	// Marshal back to JSON
	jsonBytes, err := json.Marshal(resp)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal response: %w", err)
	}
	return jsonBytes, nil
    // Return JSON bytes
}