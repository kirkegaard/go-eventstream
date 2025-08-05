package main

import (
	"go-pubsub/internal"
	"net/http"
)

func main() {
	broker := internal.NewBroker()
	handler := internal.NewHandler(broker)

	http.HandleFunc("GET /connect", handler.Connect)
	http.HandleFunc("POST /subscribe", handler.Subscribe)
	http.HandleFunc("POST /unsubscribe", handler.Unsubscribe)
	http.HandleFunc("POST /publish", handler.Publish)
	http.HandleFunc("GET /", handler.ServeStatic)

	if err := http.ListenAndServe(":8080", nil); err != nil {
		panic(err)
	}
}
