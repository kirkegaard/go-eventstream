import { Client } from './client.js';

function updateViewportInfo() {
  const vh = window.innerHeight;
  const dvh = window.visualViewport ? window.visualViewport.height : vh;
  
  document.documentElement.style.setProperty('--vh', vh + 'px');
  document.documentElement.style.setProperty('--dvh', dvh + 'px');
}

function getUrlParams() {
  return new URLSearchParams(window.location.search);
}

function showUserEntry() {
  document.getElementById('user-entry').style.display = 'flex';
  document.getElementById('chat-container').style.display = 'none';
}

function showChat() {
  document.getElementById('user-entry').style.display = 'none';
  document.getElementById('chat-container').style.display = 'flex';
}

function createMessageElement(message, isMe) {
  const template = document.getElementById('message-template');
  const messageElement = template.content.cloneNode(true).firstElementChild;
  
  if (isMe) {
    messageElement.classList.add('me');
  }
  
  messageElement.dataset.senderId = message.senderId;
  messageElement.querySelector('.username').textContent = message.senderUser || message.senderId.substring(0, 8);
  messageElement.querySelector('.body').textContent = message.data;
  
  return messageElement;
}

function createMessageBody(message) {
  const template = document.getElementById('message-body-template');
  const bodyElement = template.content.cloneNode(true).firstElementChild;
  bodyElement.textContent = message.data;
  return bodyElement;
}

function createUserJoinedElement(userName) {
  const template = document.getElementById('user-joined-template');
  const element = template.content.cloneNode(true);
  element.querySelector('.user-name').textContent = userName;
  return element;
}

function createUserLeftElement(userName) {
  const template = document.getElementById('user-left-template');
  const element = template.content.cloneNode(true);
  element.querySelector('.user-name').textContent = userName;
  return element;
}

function displayMessage(message, client) {
  const messagesContainer = document.querySelector('.messages');
  const isMe = client.connectionId === message.senderId;
  const latestMessage = messagesContainer.firstElementChild;
  
  if (latestMessage && 
      latestMessage.classList.contains('message') &&
      latestMessage.dataset.senderId === message.senderId) {
    
    const bodyElement = createMessageBody(message);
    latestMessage.appendChild(bodyElement);
  } else {
    const messageElement = createMessageElement(message, isMe);
    messagesContainer.insertBefore(messageElement, messagesContainer.firstChild);
  }
}

function displaySystemMessage(element) {
  const messagesContainer = document.querySelector('.messages');
  messagesContainer.insertBefore(element, messagesContainer.firstChild);
}

function sendMessage(client) {
  const input = document.querySelector('.message-input');
  const text = input.value.trim();
  
  if (text) {
    client.publish('messages', text);
    input.value = '';
  }
}

async function initializeChat(user) {
  const client = new Client();

  try {
    await client.connect(user);
    console.log('Connected:', client.connectionId);
    
    await client.subscribe('messages', (message) => {
      displayMessage(message, client);
    });

    await client.subscribe('join', (message) => {
      if (client.connectionId !== message.senderId) {
        const element = createUserJoinedElement(message.data);
        displaySystemMessage(element);
      }
    });

    await client.subscribe('leave', (message) => {
      if (client.connectionId !== message.senderId) {
        const element = createUserLeftElement(message.data);
        displaySystemMessage(element);
      }
    });

    const sendButton = document.querySelector('.send-button');
    const messageInput = document.querySelector('.message-input');
    
    sendButton.addEventListener('click', () => sendMessage(client));
    
    messageInput.addEventListener('keypress', (e) => {
      if (e.key === 'Enter') {
        sendMessage(client);
      }
    });
    
  } catch (error) {
    console.error('Chat error:', error);
  }
}

function handleUserEntry() {
  const joinButton = document.getElementById('join-button');
  const userInput = document.getElementById('user-input');
  
  function joinChat() {
    const user = userInput.value.trim();
    if (user) {
      window.location.href = `?user=${encodeURIComponent(user)}`;
    }
  }
  
  joinButton.addEventListener('click', joinChat);
  
  userInput.addEventListener('keypress', (e) => {
    if (e.key === 'Enter') {
      joinChat();
    }
  });
  
  userInput.focus();
}

function main() {
  updateViewportInfo();
  window.addEventListener('resize', updateViewportInfo);
  window.addEventListener('orientationchange', updateViewportInfo);
  if (window.visualViewport) {
    window.visualViewport.addEventListener('resize', updateViewportInfo);
  }
  
  const urlParams = getUrlParams();
  const user = urlParams.get('user');
  
  if (user) {
    showChat();
    initializeChat(user);
  } else {
    showUserEntry();
    handleUserEntry();
  }
}

main();
