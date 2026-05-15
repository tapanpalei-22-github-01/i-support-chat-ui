import React, { useEffect, useRef, useState } from 'react';
import './App.css';

const API_BASE = 'http://localhost:10001/api/auto/chat';

function App() {
  const [messages, setMessages] = useState([]); // { id, role: 'user'|'assistant', text, streaming? }
  const [input, setInput] = useState('');
  const [isStreaming, setIsStreaming] = useState(false);
  const abortRef = useRef(null);
  const messagesEndRef = useRef(null);

  useEffect(() => {
    messagesEndRef.current?.scrollIntoView({ behavior: 'smooth' });
  }, [messages]);

  const sendMessage = async () => {
    const text = input.trim();
    if (!text || isStreaming) return;

    const userMsg = { id: Date.now(), role: 'user', text };
    const assistantId = Date.now() + 1;
    const assistantMsg = { id: assistantId, role: 'assistant', text: '', streaming: true };
    setMessages((prev) => [...prev, userMsg, assistantMsg]);
    setInput('');
    setIsStreaming(true);

    const controller = new AbortController();
    abortRef.current = controller;

    try {
      const url = `${API_BASE}?message=${encodeURIComponent(text)}`;
      const response = await fetch(url, {
        method: 'GET',
        headers: { Accept: 'text/event-stream' },
        signal: controller.signal,
      });

      if (!response.ok || !response.body) {
        throw new Error(`HTTP ${response.status}`);
      }

      const reader = response.body.getReader();
      const decoder = new TextDecoder('utf-8');
      let buffer = '';

      const appendToAssistant = (chunk) => {
        if (!chunk) return;
        setMessages((prev) =>
          prev.map((m) => (m.id === assistantId ? { ...m, text: m.text + chunk } : m))
        );
      };

      // Parse SSE: events separated by blank line; each "data:" line contributes to data.
      while (true) {
        const { value, done } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });

        let boundary;
        while ((boundary = indexOfEventBoundary(buffer)) !== -1) {
          const rawEvent = buffer.slice(0, boundary.index);
          buffer = buffer.slice(boundary.index + boundary.length);
          appendToAssistant(parseSseEvent(rawEvent));
        }
      }

      // Flush any trailing event without terminating blank line
      if (buffer.trim().length > 0) {
        appendToAssistant(parseSseEvent(buffer));
      }
    } catch (err) {
      if (err.name !== 'AbortError') {
        setMessages((prev) =>
          prev.map((m) =>
            m.id === assistantId
              ? { ...m, text: (m.text ? m.text + '\n\n' : '') + `[Error: ${err.message}]` }
              : m
          )
        );
      }
    } finally {
      setMessages((prev) =>
        prev.map((m) => (m.id === assistantId ? { ...m, streaming: false } : m))
      );
      setIsStreaming(false);
      abortRef.current = null;
    }
  };

  const stopStreaming = () => {
    abortRef.current?.abort();
  };

  const handleKeyDown = (e) => {
    if (e.key === 'Enter' && !e.shiftKey) {
      e.preventDefault();
      sendMessage();
    }
  };

  const clearChat = () => {
    if (isStreaming) abortRef.current?.abort();
    setMessages([]);
  };

  return (
    <div className="chat-app">
      <header className="chat-header">
        <h1>i-Support Chat</h1>
        <button
          className="chat-btn clear"
          onClick={clearChat}
          disabled={messages.length === 0 && !isStreaming}
          title="Clear all messages"
        >
          Clear
        </button>
      </header>

      <main className="chat-messages">
        {messages.length === 0 && (
          <div className="chat-empty">Ask anything to get started…</div>
        )}
        {messages.map((m) => (
          <div key={m.id} className={`chat-row ${m.role}`}>
            <div className={`chat-bubble ${m.role}`}>
              {m.text || (m.streaming ? (
                <span className="dots"><span /><span /><span /></span>
              ) : '')}
              {m.streaming && m.text && <span className="cursor">▍</span>}
            </div>
          </div>
        ))}
        <div ref={messagesEndRef} />
      </main>

      <footer className="chat-input-area">
        <textarea
          className="chat-input"
          placeholder="Type your message and press Enter…"
          value={input}
          onChange={(e) => setInput(e.target.value)}
          onKeyDown={handleKeyDown}
          rows={2}
          disabled={isStreaming}
        />
        {isStreaming ? (
          <button className="chat-btn stop" onClick={stopStreaming}>Stop</button>
        ) : (
          <button
            className="chat-btn send"
            onClick={sendMessage}
            disabled={!input.trim()}
          >
            Send
          </button>
        )}
      </footer>
    </div>
  );
}

// Find next SSE event boundary (\n\n or \r\n\r\n).
function indexOfEventBoundary(buf) {
  const a = buf.indexOf('\n\n');
  const b = buf.indexOf('\r\n\r\n');
  if (a === -1 && b === -1) return -1;
  if (a === -1) return { index: b, length: 4 };
  if (b === -1) return { index: a, length: 2 };
  return a < b ? { index: a, length: 2 } : { index: b, length: 4 };
}

// Parse one SSE event block; concatenate "data:" lines (joined with \n per spec).
function parseSseEvent(block) {
  const lines = block.split(/\r?\n/);
  const dataLines = [];
  for (const line of lines) {
    if (line.startsWith('data:')) {
      dataLines.push(line.slice(5).replace(/^ /, ''));
    }
  }
  if (dataLines.length === 0) return '';
  const joined = dataLines.join('\n');
  if (joined.trim() === '[DONE]') return '';
  return joined;
}

export default App;
