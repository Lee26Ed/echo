package main

import (
	"log"
	"net/http"

	"github.com/Lee26Ed/echo/internal/ws"
)

func main() {
	mux := http.NewServeMux()
	mux.Handle("/", http.FileServer(http.Dir("./web")))
	mux.HandleFunc("/ws", ws.HandleWebSocket)
	log.Print("Starting server on :4000")
	err := http.ListenAndServe(":4000", mux)
	if err != nil {
		log.Fatal(err)
	}
}
