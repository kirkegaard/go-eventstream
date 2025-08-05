package internal

import (
	"github.com/google/uuid"
	"time"
)

type Message struct {
	ID         string    `json:"id"`
	Type       string    `json:"type"`
	SenderId   string    `json:"senderId,omitempty"`
	SenderUser string    `json:"senderUser,omitempty"`
	Data       any       `json:"data,omitempty"`
	Timestamp  time.Time `json:"timestamp"`
}

func NewMessage(msgType string, data any, senderId ...string) Message {
	msg := Message{
		ID:        uuid.New().String(),
		Type:      msgType,
		Data:      data,
		Timestamp: time.Now(),
	}
	if len(senderId) > 0 && senderId[0] != "" {
		msg.SenderId = senderId[0]
	}
	if len(senderId) > 1 && senderId[1] != "" {
		msg.SenderUser = senderId[1]
	}
	return msg
}
