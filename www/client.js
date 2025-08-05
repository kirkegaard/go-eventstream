import { EventEmitter } from './event-emitter.js';

export class Client extends EventEmitter {
  constructor() {
    super();
    this.eventSource = null;
    this.connectionId = null;
    this.connected = false;
  }

  async connect(user = null) {
    return new Promise((resolve, reject) => {
      if (!user) {
        user = "Anonymous";
      }
      this.eventSource = new EventSource(`/connect?user=${encodeURIComponent(user)}`);
      
      this.eventSource.addEventListener('connected', (event) => {
        try {
          const data = JSON.parse(event.data);
          this.connectionId = data.data.connectionId;
          this.connected = true;
          
          this.emit('connected', data);
          
          resolve(this.connectionId);
        } catch (error) {
          console.error('Error parsing connected event:', error);
          this.emit('error', error);
          reject(error);
        }
      });

      this.eventSource.addEventListener('subscribed', (event) => {
        try {
          const data = JSON.parse(event.data);
          this.emit('subscribed', data);
        } catch (error) {
          console.error('Error parsing subscribed event:', error);
          this.emit('error', error);
        }
      });

      this.eventSource.addEventListener('disconnected', (event) => {
        this.connected = false;
        this.connectionId = null;
        this.emit('disconnected');
      });

      this.eventSource.onerror = (error) => {
        // Silence errors for now since it'll trigger on refresh
        // console.error('EventSource error:', error);
        this.emit('error', error);
        if (!this.connected) {
          reject(error);
        }
      };
    });
  }

  async subscribe(topic, handler) {
    if (!this.connected || !this.connectionId) {
      throw new Error('Not connected.');
    }

    if (handler) {
      this.on(`message:${topic}`, handler);
    }
    
    this.eventSource.addEventListener(`message:${topic}`, (event) => {
      try {
        const message = JSON.parse(event.data);
        
        this.emit('message', message);
        this.emit(`message:${topic}`, message);
      } catch (error) {
        console.error('Error parsing message event:', error);
        this.emit('error', error);
      }
    });

    const response = await fetch('/subscribe', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({
        connectionId: this.connectionId,
        topic: topic
      })
    });

    if (!response.ok) {
      throw new Error(`Failed to subscribe to ${topic}: ${response.statusText}`);
    }

    return await response.json();
  }

  async unsubscribe(topic) {
    if (!this.connected || !this.connectionId) {
      throw new Error('Not connected. Call connect() first.');
    }

    delete this.listeners[`message:${topic}`];

    const response = await fetch('/unsubscribe', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({
        connectionId: this.connectionId,
        topic: topic
      })
    });

    if (!response.ok) {
      throw new Error(`Failed to unsubscribe from ${topic}: ${response.statusText}`);
    }

    return await response.json();
  }

  async publish(topic, data) {
    if (!this.connected || !this.connectionId) {
      throw new Error('Not connected. Call connect() first.');
    }

    const response = await fetch('/publish', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({ 
        connectionId: this.connectionId,
        topic: topic,
        data: data 
      })
    });

    if (!response.ok) {
      throw new Error(`Failed to publish to ${topic}: ${response.statusText}`);
    }

    return await response.json();
  }

  disconnect() {
    if (this.eventSource) {
      this.eventSource.close();
      this.eventSource = null;
      this.connected = false;
      this.connectionId = null;
      this.emit('disconnected');
    }
  }
}
