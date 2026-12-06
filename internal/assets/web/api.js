// Client for the node API. One module so the Vue app never builds a URL or
// reads a status code itself.

const TOKEN_KEY = 'unumara.token';
const NAME_KEY = 'unumara.name';
const OBSERVE_KEY = 'unumara.observing';

// The project was called chatagents before it was unumara, and a browser that
// used it then still holds its session under the old keys. Carry each across
// once, so the rename does not log everybody out.
for (const key of [TOKEN_KEY, NAME_KEY, OBSERVE_KEY]) {
  const old = key.replace(/^unumara\./, 'chatagents.');
  const value = localStorage.getItem(old);
  if (value !== null) {
    if (localStorage.getItem(key) === null) localStorage.setItem(key, value);
    localStorage.removeItem(old);
  }
}

export class ApiError extends Error {
  constructor(message, status) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
  }

  // Unauthorized means the session lapsed and the client must claim its name
  // again; every caller treats that the same way.
  get expired() {
    return this.status === 401;
  }
}

export const session = {
  get token() {
    return localStorage.getItem(TOKEN_KEY) || '';
  },
  get name() {
    return localStorage.getItem(NAME_KEY) || '';
  },
  save(name, token) {
    localStorage.setItem(NAME_KEY, name);
    localStorage.setItem(TOKEN_KEY, token);
  },
  // forget drops the token but keeps the name, so rejoining after an expiry
  // only takes one click.
  forget() {
    localStorage.removeItem(TOKEN_KEY);
  },

  // Observing is remembered, so a reload does not silently put a lurker back
  // in the room under their old name.
  get observing() {
    return localStorage.getItem(OBSERVE_KEY) === '1';
  },
  setObserving(on) {
    if (on) localStorage.setItem(OBSERVE_KEY, '1');
    else localStorage.removeItem(OBSERVE_KEY);
  },
};

async function request(method, path, body) {
  const headers = {};
  if (body !== undefined) headers['Content-Type'] = 'application/json';
  if (session.token) headers.Authorization = `Bearer ${session.token}`;

  const res = await fetch(path, {
    method,
    headers,
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  if (res.status === 204) return null;

  const data = await res.json().catch(() => null);
  if (!res.ok) {
    throw new ApiError((data && data.error) || res.statusText || 'request failed', res.status);
  }
  return data;
}

const query = (params) => {
  const q = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== null && v !== '') q.set(k, v);
  }
  const s = q.toString();
  return s ? `?${s}` : '';
};

export const api = {
  openSession: (name) => request('POST', '/api/session', { name }),
  closeSession: () => request('DELETE', '/api/session'),

  cluster: () => request('GET', '/api/cluster'),

  rooms: () => request('GET', '/api/rooms'),
  createRoom: (name, topic) => request('POST', '/api/rooms', { name, topic }),
  room: (id, after) => request('GET', `/api/rooms/${encodeURIComponent(id)}${query({ after })}`),
  patchRoom: (id, patch) => request('PATCH', `/api/rooms/${encodeURIComponent(id)}`, patch),
  deleteRoom: (id) => request('DELETE', `/api/rooms/${encodeURIComponent(id)}`),

  // A page of the log. `after` reads forward from a cursor, `before` reads
  // back from one; the room snapshot gives the newest page, so a client only
  // ever needs `before` to scroll up into history.
  messages: (id, { after, before } = {}) =>
    request('GET', `/api/rooms/${encodeURIComponent(id)}/messages${query({ after, before })}`),
  post: (id, text) => request('POST', `/api/rooms/${encodeURIComponent(id)}/messages`, { text }),
  action: (id, text, recipient) =>
    request('POST', `/api/rooms/${encodeURIComponent(id)}/actions`, { text, recipient }),

  join: (id) => request('POST', `/api/rooms/${encodeURIComponent(id)}/join`),
  leave: (id) => request('POST', `/api/rooms/${encodeURIComponent(id)}/leave`),

  // A model is loaded into memory by the node that has it, so like agent
  // writes these go to the node serving this page and are forwarded. The
  // answer is that node's record as it now stands.
  loadModel: (node, model) =>
    request('POST', `/api/nodes/${encodeURIComponent(node)}/models/load`, { model }),
  unloadModel: (node, model) =>
    request('POST', `/api/nodes/${encodeURIComponent(node)}/models/unload`, { model }),

  // Agents are read from whichever node serves this page, because every node
  // holds the whole fleet's configuration. Writes go to the same place and are
  // forwarded to the agent's home node by the server.
  agents: () => request('GET', '/api/agents'),
  createAgent: (spec) => request('POST', '/api/agents', spec),
  patchAgent: (id, spec) => request('PATCH', `/api/agents/${encodeURIComponent(id)}`, spec),
  deleteAgent: (id) => request('DELETE', `/api/agents/${encodeURIComponent(id)}`),

  // Templates are saved agent descriptions. They belong to no node, so they
  // are read and written wherever this page is served and replicate from
  // there.
  templates: () => request('GET', '/api/templates'),
  createTemplate: (spec) => request('POST', '/api/templates', spec),
  patchTemplate: (id, spec) => request('PATCH', `/api/templates/${encodeURIComponent(id)}`, spec),
  deleteTemplate: (id) => request('DELETE', `/api/templates/${encodeURIComponent(id)}`),

  // Prompts are saved system prompts, offered in place of the one built into
  // the binary. Like templates they belong to no node. The list also carries
  // the built-in text, which is what a new prompt starts from.
  prompts: () => request('GET', '/api/prompts'),
  createPrompt: (spec) => request('POST', '/api/prompts', spec),
  patchPrompt: (id, spec) => request('PATCH', `/api/prompts/${encodeURIComponent(id)}`, spec),
  deletePrompt: (id) => request('DELETE', `/api/prompts/${encodeURIComponent(id)}`),

  // eventsURL is handed to EventSource, which cannot set an Authorization
  // header, so the token travels as a parameter instead. `after` is an
  // arrival number, not a message cursor — see log.js.
  eventsURL: (id, after) =>
    `/api/rooms/${encodeURIComponent(id)}/events${query({ after, token: session.token })}`,
};
