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
// which is also the node whose models you may choose from. roomID is where it
// starts, and is usually empty: an agent is configured apart from any room and
// seated in one when wanted there.
export function blankAgent(roomID, homeNode) {
  return {
    id: '',
    home: homeNode || '',
    room: roomID || '',
    name: '',
    model: '',
    persona: '',
    // prompt is the id of a saved system prompt; '' is the built-in one.
    prompt: '',
    mode: 'passive',
    enabled: true,
    params: defaultParams(),
    // template is the saved description the form was filled from, if any.
    // Client-side only: the form is sent in full, so the server never has
    // to resolve it, and clearing a field the template set stays cleared.
    template: '',
  };
}

// fillFromTemplate copies a saved description into the form, leaving where the
// agent will live — its room and home node — alone. The model is taken only if
// the home node has it: a template saved on the machine with the big GPU
// describes a model the laptop may not hold, and that is for the operator to
// resolve, not for the form to pretend otherwise.
export function fillFromTemplate(form, tpl, models) {
  form.template = tpl.id;
  form.name = tpl.name;
  form.model = (models || []).includes(tpl.model) ? tpl.model : '';
  form.persona = tpl.persona || '';
  form.prompt = tpl.prompt || '';
  form.mode = tpl.mode || 'passive';
  form.params = { ...defaultParams(), ...(tpl.params || {}) };
  return form;
}

// templateSpecFrom reduces an agent — the form being edited, or a record from
// the list — to what a template keeps: everything but where it lives.
export function templateSpecFrom(source, name) {
  return {
    name: (name || source.name || '').trim(),
    model: source.model || '',
    persona: source.persona || '',
    prompt: source.prompt || '',
    mode: source.mode || 'passive',
    params: {
      temperature: Number(source.params.temperature),
      cooldown_seconds: Number(source.params.cooldown_seconds),
      history: Number(source.params.history),
      silence_seconds: Number(source.params.silence_seconds),
      max_followups: Number(source.params.max_followups),
      greet: !!source.params.greet,
    },
  };
}

// blankPrompt is the prompt editor's starting state: the built-in text, so
// the usual change — a tweak to the wording — starts from what runs today.
export function blankPrompt(defaultText) {
  return { id: '', name: '', text: defaultText || '' };
}

// promptFormFor copies a saved prompt into the editor.
export function promptFormFor(prompt) {
  return { id: prompt.id, name: prompt.name, text: prompt.text || '' };
}

// promptSpecFrom reduces the editor to what the API takes.
export function promptSpecFrom(form) {
  return { name: form.name.trim(), text: form.text };
}

// promptLabel names the prompt an agent or template uses, for the list. An id
// nothing here resolves is shown as such rather than hidden: it may be a
// prompt deleted from under the agent, which is worth seeing.
export function promptLabel(id, prompts) {
  if (!id) return '';
  const p = (prompts || []).find((x) => x.id === id);
  return p ? p.name : 'missing prompt';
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
    prompt: agent.prompt || '',
    mode: agent.mode,
    enabled: agent.enabled,
    params: { ...defaultParams(), ...(agent.params || {}) },
    template: '',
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
    prompt: form.prompt || '',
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
  // An agent in no room is not running, and the reason is that it has nowhere
  // to run rather than that it is off or starting: say which. The record is
  // replicated, so this is known for an agent on another node too.
  if (!status.agent.room) return status.agent.enabled ? 'no room' : 'off';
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
    .map((n) => ({ id: n.id, name: n.name, self: !!n.self, models: n.models, loaded: n.loaded || [] }));
}

// inMemory reports whether a node currently holds a model loaded. A node from
// an older build publishes no such list, which reads as "not known to be",
// the same as not loaded: the badge is a hint, not a promise.
export function inMemory(node, model) {
  return !!node && (node.loaded || []).includes(model);
}

// modelSummary is the one-line account of a node's models for the cluster
// list: how many it has, and how many of those are in memory right now.
export function modelSummary(node) {
  const n = (node.models || []).length;
  if (n === 0) return 'no models';
  const loaded = (node.loaded || []).filter((m) => node.models.includes(m)).length;
  return `${n} model(s)` + (loaded ? `, ${loaded} in memory` : '');
}
