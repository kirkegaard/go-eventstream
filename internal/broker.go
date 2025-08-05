package internal

import (
	"fmt"
	"sync"

	"github.com/google/uuid"
)

type Subscriber struct {
	ID      string
	Channel chan Message
}

type Connection struct {
	ID      string
	User    string
	Channel chan Message
	Topics  map[string]bool
	mu      sync.RWMutex
}

type Broker struct {
	topics      map[string]map[string]*Subscriber
	connections map[string]*Connection
	mu          sync.RWMutex
}

func NewBroker() *Broker {
	return &Broker{
		topics:      make(map[string]map[string]*Subscriber),
		connections: make(map[string]*Connection),
	}
}

func (b *Broker) Subscribe(topic string) *Subscriber {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.topics[topic] == nil {
		b.topics[topic] = make(map[string]*Subscriber)
	}

	subscriber := &Subscriber{
		ID:      uuid.New().String(),
		Channel: make(chan Message, 100),
	}

	b.topics[topic][subscriber.ID] = subscriber

	return subscriber
}

func (b *Broker) Unsubscribe(topic string, subscriberID string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	subscribers, exists := b.topics[topic]
	if !exists {
		return fmt.Errorf("Topic not found: %s", topic)
	}

	subscriber, exists := subscribers[subscriberID]
	if !exists {
		return fmt.Errorf("Subscriber not found: %s", subscriberID)
	}

	close(subscriber.Channel)
	delete(subscribers, subscriberID)

	if len(subscribers) == 0 {
		delete(b.topics, topic)
	}

	return nil
}

func (b *Broker) CreateConnection(user string) *Connection {
	b.mu.Lock()
	defer b.mu.Unlock()

	connection := &Connection{
		ID:      uuid.New().String(),
		User:    user,
		Channel: make(chan Message, 100),
		Topics:  make(map[string]bool),
	}

	b.connections[connection.ID] = connection
	return connection
}

func (b *Broker) GetConnection(connectionID string) (*Connection, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	connection, exists := b.connections[connectionID]
	if !exists {
		return nil, fmt.Errorf("connection not found: %s", connectionID)
	}
	return connection, nil
}

func (b *Broker) CloseConnection(connectionID string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	connection, exists := b.connections[connectionID]
	if !exists {
		return fmt.Errorf("connection not found: %s", connectionID)
	}

	connection.mu.RLock()
	topics := make([]string, 0, len(connection.Topics))
	for topic := range connection.Topics {
		topics = append(topics, topic)
	}
	connection.mu.RUnlock()

	for _, topic := range topics {
		b.unsubscribeConnectionFromTopic(connectionID, topic)
	}

	close(connection.Channel)
	delete(b.connections, connectionID)
	return nil
}

func (b *Broker) SubscribeConnection(connectionID, topic string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	connection, exists := b.connections[connectionID]
	if !exists {
		return fmt.Errorf("connection not found: %s", connectionID)
	}

	if b.topics[topic] == nil {
		b.topics[topic] = make(map[string]*Subscriber)
	}

	subscriber := &Subscriber{
		ID:      connectionID + ":" + topic,
		Channel: connection.Channel,
	}

	b.topics[topic][subscriber.ID] = subscriber

	connection.mu.Lock()
	connection.Topics[topic] = true
	connection.mu.Unlock()

	return nil
}

func (b *Broker) UnsubscribeConnection(connectionID, topic string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.unsubscribeConnectionFromTopic(connectionID, topic)
}

func (b *Broker) unsubscribeConnectionFromTopic(connectionID, topic string) error {
	connection, exists := b.connections[connectionID]
	if !exists {
		return fmt.Errorf("connection not found: %s", connectionID)
	}

	subscriberID := connectionID + ":" + topic
	subscribers, exists := b.topics[topic]
	if !exists {
		return fmt.Errorf("topic not found: %s", topic)
	}

	delete(subscribers, subscriberID)
	if len(subscribers) == 0 {
		delete(b.topics, topic)
	}

	connection.mu.Lock()
	delete(connection.Topics, topic)
	connection.mu.Unlock()

	return nil
}

func (b *Broker) Publish(topic string, senderId string, data string) error {
	b.mu.RLock()
	defer b.mu.RUnlock()

	subscribers, exists := b.topics[topic]
	if !exists {
		return fmt.Errorf("no subscribers for topic %s", topic)
	}

	connection, exists := b.connections[senderId]
	var senderUser string
	if exists {
		senderUser = connection.User
	} else {
		senderUser = "Unknown"
	}

	message := NewMessage("message:"+topic, data, senderId, senderUser)

	for _, subscriber := range subscribers {
		select {
		case subscriber.Channel <- message:
		default:
			fmt.Printf("Warning: subscriber %s channel is full, dropping message\n", subscriber.ID)
		}
	}

	return nil
}
