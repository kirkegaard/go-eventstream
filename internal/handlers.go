package internal

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
)

type Writer struct {
	http.ResponseWriter
	flusher http.Flusher
}

func (w *Writer) WriteMessage(msg Message) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}

	fmt.Fprintf(w.ResponseWriter, "event: %s\n", msg.Type)
	fmt.Fprintf(w.ResponseWriter, "id: %s\n", msg.ID)
	fmt.Fprintf(w.ResponseWriter, "data: %s\n\n", data)

	w.flusher.Flush()
	return nil
}

type Handler struct {
	broker *Broker
}

func NewHandler(b *Broker) *Handler {
	return &Handler{
		broker: b,
	}
}

func (h *Handler) Connect(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming unsupported!", http.StatusInternalServerError)
		return
	}

	user := r.URL.Query().Get("user")
	if user == "" {
		user = "Anonymous"
	}

	writer := &Writer{ResponseWriter: w, flusher: flusher}
	connection := h.broker.CreateConnection(user)
	defer func() {
		h.broker.Publish("leave", connection.ID, connection.User)
		h.broker.CloseConnection(connection.ID)
	}()

	log.Printf("Client joined: %s (user: %s)", connection.ID, connection.User)

	writer.WriteMessage(NewMessage("connected", map[string]string{"connectionId": connection.ID}))

	h.broker.Publish("join", connection.ID, connection.User)

	for {
		select {
		case message, ok := <-connection.Channel:
			if !ok {
				return
			}

			writer.WriteMessage(message)
		case <-r.Context().Done():
			writer.WriteMessage(NewMessage("disconnected", nil))
			return
		}
	}
}

func (h *Handler) Subscribe(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ConnectionID string `json:"connectionId"`
		Topic        string `json:"topic"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	if err := h.broker.SubscribeConnection(req.ConnectionID, req.Topic); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	log.Printf("Connection %s subscribed to topic: %s", req.ConnectionID, req.Topic)

	connection, err := h.broker.GetConnection(req.ConnectionID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	select {
	case connection.Channel <- NewMessage("subscribed", map[string]string{"topic": req.Topic}):
	default:
		log.Printf("Warning: connection %s channel is full", req.ConnectionID)
	}

	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "subscribed"})
}

func (h *Handler) Unsubscribe(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ConnectionID string `json:"connectionId"`
		Topic        string `json:"topic"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	if err := h.broker.UnsubscribeConnection(req.ConnectionID, req.Topic); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	log.Printf("Connection %s unsubscribed from topic: %s", req.ConnectionID, req.Topic)

	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "unsubscribed"})
}

func (h *Handler) Publish(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ConnectionID string `json:"connectionId"`
		Topic        string `json:"topic"`
		Data         string `json:"data"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	if err := h.broker.Publish(req.Topic, req.ConnectionID, req.Data); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	log.Printf("Published message to topic: %s from connection: %s", req.Topic, req.ConnectionID)

	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "published"})
}

func (h *Handler) ServeStatic(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/" {
		http.ServeFile(w, r, "www/index.html")
		return
	}

	http.ServeFile(w, r, "www"+r.URL.Path)
}
