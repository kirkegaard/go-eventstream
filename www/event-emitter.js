export class EventEmitter {
  constructor() {
    this.listeners = {};
  }

  on(eventName, callback) {
    if (!this.listeners[eventName]) {
      this.listeners[eventName] = [];
    }

    this.listeners[eventName].push(callback);

    return {
      unsubscribe: () => {
        this.listeners[eventName] = this.listeners[eventName].filter(
          (cb) => cb !== callback
        );
      }
    };
  }

  emit(eventName, ...args) {
    if (this.listeners[eventName]) {
      return this.listeners[eventName].map((cb) => cb(...args));
    }
    return [];
  }

  off(eventName, callback) {
    if (this.listeners[eventName]) {
      this.listeners[eventName] = this.listeners[eventName].filter(
        (cb) => cb !== callback
      );
    }
  }
}