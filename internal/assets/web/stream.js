// The live event stream.
//
// EventSource is doing real work for us here: it reconnects on its own and
// replays the last event id it saw, which is the room cursor, so an ordinary
// network blip is invisible and needs no code. The one case it cannot handle is
// the server deciding this reader fell too far behind to catch up — that
// arrives as a `resync` event, and the only correct response is to reload the
// room from scratch.

import { api } from './api.js';

export function openStream(roomId, cursor, handlers) {
  const source = new EventSource(api.eventsURL(roomId, cursor));
  let closed = false;

  const on = (name, fn) =>
    source.addEventListener(name, (event) => {
      if (closed) return;
      let payload;
      try {
        payload = JSON.parse(event.data);
      } catch {
        return; // not ours to interpret; ignore rather than break the stream
      }
      // The frame id is the arrival position. EventSource replays it as
      // Last-Event-ID on reconnect by itself, which is most of why this is
      // SSE and not a hand-rolled poll.
      fn(payload, Number(event.lastEventId) || 0);
    });

  on('message', (ev, arrived) => handlers.onMessage?.(ev.message, arrived));
  on('presence', (ev) => handlers.onPresence?.(ev.participants || []));
  on('room', (ev) => handlers.onRoom?.(ev.room_info));
  // A draft is what an agent on this node has written so far. It carries no
  // id on purpose: it is not a position in the log, and a reconnect must not
  // try to resume from one.
  on('draft', (ev) => handlers.onDraft?.(ev.draft));
  on('resync', () => {
    // The server closes the stream straight after this, so stop listening and
    // let the caller start again.
    close();
    handlers.onResync?.();
  });

  source.onopen = () => {
    if (!closed) handlers.onStatus?.('live');
  };
  source.onerror = () => {
    if (closed) return;
    // readyState CLOSED means it has given up; anything else means it is
    // retrying on its own and will call onopen when it succeeds.
    handlers.onStatus?.(source.readyState === EventSource.CLOSED ? 'offline' : 'reconnecting');
  };

  function close() {
    if (closed) return;
    closed = true;
    source.close();
  }

  return { close };
}
