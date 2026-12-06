// Fetch belongs to this private checkpoint provider only. The installed pi-ai
// parser still validates content, output items, failures, usage and stop reasons.
const terminals = new Set(['response.completed', 'response.incomplete', 'response.failed']);
const statuses = { completed: 'response.completed', incomplete: 'response.incomplete', failed: 'response.failed', cancelled: 'response.failed' };

function frameResult(lines) {
  const data = lines.filter(line => line.startsWith('data:')).map(line => line.slice(5).replace(/^ /, '')).join('\n');
  let event;
  try { event = JSON.parse(data); } catch { return { text: `${lines.join('\n')}\n\n`, terminal: false }; }
  // A bare [DONE], socket EOF or partial text is never proof of success. The
  // gateway alias needs an explicit terminal response status, including errors.
  if (event?.type === 'response.done') {
    const type = statuses[event.response?.status];
    if (!type) throw new Error('Invalid Responses terminal: response.done has no explicit terminal status');
    event = { ...event, type };
    if (event.response.status === 'cancelled') event = { ...event, response: { ...event.response, status: 'failed', error: event.response.error ?? { code: 'cancelled', message: 'Response was cancelled' } } };
    return { text: `event: ${event.type}\ndata: ${JSON.stringify(event)}\n\n`, terminal: true };
  }
  if (terminals.has(event?.type)) {
    if (statuses[event.response?.status] !== event.type) throw new Error('Invalid Responses terminal: event type and response status do not agree');
    return { text: `${lines.join('\n')}\n\n`, terminal: true };
  }
  return { text: `${lines.join('\n')}\n\n`, terminal: false };
}

export function terminalResponsesFetch(fetcher = globalThis.fetch) {
  return async (url, options) => {
    const response = await fetcher(url, options);
    if (!response.ok || !response.body || !/^text\/event-stream\b/i.test(response.headers.get('content-type') ?? '')) return response;
    const reader = response.body.getReader();
    const decoder = new TextDecoder();
    const encoder = new TextEncoder();
    let lineParts = [];
    let frame = [];
    let skipLF = false;
    let ended = false;
    let emitted = 0;
    let eventChars = 0;
    const cancel = reason => { void reader.cancel(reason).catch(() => {}); };
    function endLine(controller) {
      const line = lineParts.join('');
      lineParts = [];
      if (line) { frame.push(line); return; }
      if (!frame.length) return;
      const result = frameResult(frame);
      frame = [];
      eventChars = 0;
      controller.enqueue(encoder.encode(result.text));
      emitted++;
      if (result.terminal) {
        ended = true;
        controller.close();
        // Do not await a server's transport cleanup after its authoritative
        // terminal event, or ask it for another byte/EOF.
        cancel('Checkpoint received a terminal Responses event');
      }
    }
    function consume(text, controller) {
      if (skipLF && text.startsWith('\n')) text = text.slice(1);
      skipLF = false;
      let start = 0;
      for (let i = 0; i < text.length && !ended; i++) {
        if (text[i] !== '\r' && text[i] !== '\n') continue;
        lineParts.push(text.slice(start, i));
        if (text[i] === '\r') {
          if (text[i + 1] === '\n') i++;
          else if (i + 1 === text.length) skipLF = true;
        }
        start = i + 1;
        endLine(controller);
      }
      if (!ended && start < text.length) lineParts.push(text.slice(start));
      eventChars += text.length;
      if (!ended && eventChars > 16 * 1024 * 1024) throw new Error('Responses SSE event exceeds the checkpoint safety limit');
    }
    const body = new ReadableStream({
      async pull(controller) {
        try {
          while (!ended) {
            const item = await reader.read();
            if (item.done) {
              consume(decoder.decode(), controller);
              if (ended) return;
              // Like the SDK, flush a final SSE event even without a blank line.
              if (lineParts.length) endLine(controller);
              if (frame.length && !ended) endLine(controller);
              if (!ended) { ended = true; controller.close(); }
              return;
            }
            const before = emitted;
            consume(decoder.decode(item.value, { stream: true }), controller);
            if (ended || emitted > before) return;
          }
        } catch (error) {
          if (!ended) { ended = true; controller.error(error); cancel(error); }
        }
      },
      cancel(reason) { ended = true; cancel(reason); },
    }, { highWaterMark: 0 });
    const headers = new Headers(response.headers);
    headers.delete('content-length');
    headers.delete('content-encoding');
    return new Response(body, { status: response.status, statusText: response.statusText, headers });
  };
}
