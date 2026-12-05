// Agent configuration: the shape of the form and the defaults behind it.
//
// Kept apart from app.js because this is the one part of the client that is a
// settings form rather than a chat view, and the two have nothing in common.

export const MODES = [
  { value: 'passive', label: 'Passive', hint: 'Replies when spoken to, and lets conversations end.' },
  { value: 'assertive', label: 'Assertive', hint: 'Pursues its point, and follows up when the room goes quiet.' },
];

export function defaultParams() {
  return {
    temperature: 0.8,
    cooldown_seconds: 4,
    history: 40,
    silence_seconds: 45,
    max_followups: 2,
    greet: true,
  };
}

// blankAgent is the form's starting state. home is the node that will run it,
// which is also the node whose models you may choose from.
export function blankAgent(roomID, homeNode) {
  return {
    id: '',
    home: homeNode || '',
    room: roomID || '',
    name: '',
    model: '',
    persona: '',
    mode: 'passive',
    enabled: true,
    params: defaultParams(),
  };
}

// formFor copies an existing agent into an editable form, so cancelling an
// edit cannot leave half-typed values in the list.
export function formFor(agent) {
  return {
    id: agent.id,
    home: agent.home,
    room: agent.room,
    name: agent.name,
    model: agent.model,
    persona: agent.persona || '',
    mode: agent.mode,
    enabled: agent.enabled,
    params: { ...defaultParams(), ...(agent.params || {}) },
  };
}

// specFrom reduces a form to what the API needs. On an update, home is left
// out: moving an agent between machines is a create-and-delete, not an edit,
// since the record can only be written by the node that runs it.
export function specFrom(form, { creating }) {
  const spec = {
    room: form.room,
    name: form.name.trim(),
    model: form.model,
    persona: form.persona,
    mode: form.mode,
    enabled: form.enabled,
    params: {
      temperature: Number(form.params.temperature),
      cooldown_seconds: Number(form.params.cooldown_seconds),
      history: Number(form.params.history),
      silence_seconds: Number(form.params.silence_seconds),
      max_followups: Number(form.params.max_followups),
      greet: !!form.params.greet,
    },
  };
  if (creating) spec.home = form.home;
  return spec;
}

// stateLabel turns a run state into something worth reading. "remote" is not a
// failure: it means the agent runs on another node, which does not publish its
// live state, so this node genuinely cannot say what it is doing.
export function stateLabel(status) {
  switch (status.state) {
    case 'thinking': return 'thinking';
    // An agent waiting its turn, or waiting for a person to break up an
    // exchange, is not the same as one with nothing to say — and a watcher
    // wondering why the room went quiet deserves the actual answer.
    case 'idle': return status.waiting ? 'waiting' : 'listening';
    case 'stopped': return status.agent.enabled ? 'starting' : 'off';
    case 'error': return 'error';
    case 'remote': return 'on another node';
    default: return status.state;
  }
}

// modelsByNode groups the cluster's model inventories for the picker, so it is
// obvious which machine each model would run on.
export function modelsByNode(nodes) {
  return (nodes || [])
    .filter((n) => (n.models || []).length > 0)
    .map((n) => ({ id: n.id, name: n.name, self: !!n.self, models: n.models }));
}
