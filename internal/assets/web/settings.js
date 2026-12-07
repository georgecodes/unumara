// The settings view: agents, templates, system prompts and node settings for
// the whole cluster.
//
// Configuration lives here rather than inside a room because an agent is
// configured apart from any room — made first, seated later, moved at will —
// and templates and prompts belong to no room at all. A room's own Agents
// panel is only a view of who is in it, with a way to seat and unseat them.
//
// A composable rather than a component: the client has no build step and the
// template is in index.html, so this module owns the state and the actions,
// and app.js hands the lot to Vue alongside the chat view's own.

import { api, ApiError } from './api.js';
import {
  blankAgent, formFor, specFrom, modelsByNode,
  fillFromTemplate, templateSpecFrom,
  blankPrompt, promptFormFor, promptSpecFrom, promptLabel,
} from './agents.js';

// How often to re-read agent status while something is showing it. Live state
// is not replicated — it changes every few seconds and only a watching
// operator cares — so it is polled rather than pushed.
export const AGENTS_MS = 3_000;

// useAgentSettings takes the chat view's refs it needs to read — the cluster,
// the rooms, whether this session may write — and the shared busy flag,
// notice line and error handler, so a save here reads like a save anywhere
// else in the client.
export function useAgentSettings({ nodes, node, roomList, canWrite, busy, notice, handle }) {
  const { ref, computed } = Vue;

  const agents = ref([]);
  const agentForm = ref(null);
  const agentError = ref('');
  const templates = ref([]);
  const prompts = ref([]);
  const defaultPrompt = ref('');
  const placeholders = ref([]);
  const promptForm = ref(null);
  const promptError = ref('');
  let timer = null;

  // An expired session is handled in one place; anything else is shown
  // beside the thing that failed rather than in the room's error bar.
  function fail(err, target) {
    if (err instanceof ApiError && err.expired) handle(err);
    else target.value = err.message || String(err);
  }

  async function loadAgents() {
    try {
      const res = await api.agents();
      agents.value = res.agents || [];
      // Templates ride the same timer: they are few, and one saved on
      // another node should turn up here without a reload.
      const saved = await api.templates();
      templates.value = saved.templates || [];
      // So do prompts, for the same reason.
      const sys = await api.prompts();
      prompts.value = sys.prompts || [];
      defaultPrompt.value = sys.default || '';
      placeholders.value = sys.placeholders || [];
    } catch (err) {
      handle(err);
    }
  }

  // watch starts polling, once, however many views ask; unwatch stops it.
  // The caller decides when nothing is left showing agents.
  function watch() {
    if (timer) return;
    loadAgents();
    timer = setInterval(loadAgents, AGENTS_MS);
  }
  function unwatch() {
    if (timer) clearInterval(timer);
    timer = null;
  }

  function closeForms() {
    agentForm.value = null;
    promptForm.value = null;
    agentError.value = '';
    promptError.value = '';
    nodeError.value = '';
  }

  // --- agents -------------------------------------------------------------

  const modelChoices = computed(() => modelsByNode(nodes.value));
  // Which models the chosen home node has. Picking a model from a machine
  // that does not have it would fail only once the agent tried to start, so
  // the form narrows the list instead.
  const modelsForHome = computed(() => {
    const home = agentForm.value && agentForm.value.home;
    const found = modelChoices.value.find((n) => n.id === home);
    return found ? found.models : [];
  });
  // Rooms an agent may be put in. Archived rooms are left out — an archived
  // transcript is finished, and an agent parked in one would sit there doing
  // nothing — except the room the agent is already in, so an edit that
  // touches nothing else is not refused for want of an option.
  const roomChoicesFor = (current) =>
    roomList.value.filter((r) => r.state !== 'archived' || r.id === current);
  // Whether the open edit would move the agent, so the form can say what
  // that means before it happens: the agent leaves one room and joins the
  // other, and both rooms see it.
  const agentMoving = computed(() => {
    const form = agentForm.value;
    if (!form || !form.id) return false;
    const live = agents.value.find((a) => a.agent.id === form.id);
    return !!live && !!live.agent.room && !!form.room && live.agent.room !== form.room;
  });

  // newAgent opens the form. roomID is where the agent starts, and is
  // usually empty: an agent is made here and seated afterwards.
  function newAgent(roomID = '') {
    if (!canWrite.value) return;
    agentError.value = '';
    // Default to this node, which is the one whose models we can be sure of.
    const self = nodes.value.find((n) => n.self);
    agentForm.value = blankAgent(roomID, self ? self.id : node.value.node_id);
  }

  function editAgent(status) {
    if (!canWrite.value) return;
    agentError.value = '';
    agentForm.value = formFor(status.agent);
  }

  function cancelAgentForm() {
    agentForm.value = null;
    agentError.value = '';
  }

  async function saveAgent() {
    const form = agentForm.value;
    if (!form || busy.value || !canWrite.value) return;
    const creating = !form.id;
    busy.value = true;
    agentError.value = '';
    try {
      const spec = specFrom(form, { creating });
      if (creating) await api.createAgent(spec);
      else await api.patchAgent(form.id, spec);
      agentForm.value = null;
      await loadAgents();
    } catch (err) {
      fail(err, agentError);
    } finally {
      busy.value = false;
    }
  }

  async function setAgentEnabled(status, enabled) {
    if (!canWrite.value) return;
    try {
      await api.patchAgent(status.agent.id, { enabled });
      await loadAgents();
    } catch (err) {
      fail(err, agentError);
    }
  }

  // setAgentRoom seats an agent in a room, or with '' takes it out of the
  // one it is in. Either is an ordinary edit of the record: the home node
  // does the leaving and joining, and the room sees it as it would anyone.
  async function setAgentRoom(status, roomID) {
    if (!canWrite.value || status.agent.room === roomID) return;
    agentError.value = '';
    try {
      await api.patchAgent(status.agent.id, { room: roomID || '' });
      await loadAgents();
    } catch (err) {
      fail(err, agentError);
    }
  }

  async function removeAgent(status) {
    if (!canWrite.value) return;
    const where = status.agent.room ? ' Its messages stay in the room.' : '';
    if (!window.confirm(`Delete the agent "${status.agent.name}"?${where}`)) return;
    try {
      await api.deleteAgent(status.agent.id);
      if (agentForm.value && agentForm.value.id === status.agent.id) agentForm.value = null;
      await loadAgents();
    } catch (err) {
      fail(err, agentError);
    }
  }

  // --- templates ----------------------------------------------------------
  //
  // A template is an agent's description with no room and no home node, so
  // an agent can be deleted and rebuilt, or the same character started on
  // another machine, without retyping it.

  // The template the open form was filled from names a model this node
  // lacks; say so rather than leave a blank model picker to be puzzled over.
  const templateModelMissing = computed(() => {
    const form = agentForm.value;
    if (!form || !form.template) return '';
    const tpl = templates.value.find((t) => t.id === form.template);
    if (!tpl || !tpl.model || modelsForHome.value.includes(tpl.model)) return '';
    return tpl.model;
  });

  function applyTemplate() {
    const form = agentForm.value;
    if (!form) return;
    const tpl = templates.value.find((t) => t.id === form.template);
    if (tpl) fillFromTemplate(form, tpl, modelsForHome.value);
  }

  // useTemplate starts a new agent from a saved description. In no room: the
  // room is chosen in the form, or afterwards.
  function useTemplate(tpl) {
    if (!canWrite.value) return;
    newAgent('');
    agentForm.value.template = tpl.id;
    applyTemplate();
  }

  // saveTemplate keeps a description of the agent being edited, or of one in
  // the list. A template of the same name is replaced, with a confirmation,
  // since "save marina again" almost always means "update marina".
  async function saveTemplate(source) {
    if (!canWrite.value || busy.value) return;
    const name = window.prompt('Save this agent as a template called:', source.name || '');
    if (name === null) return;
    const spec = templateSpecFrom(source, name);
    if (!spec.name) return;
    const existing = templates.value.find((t) => t.name.toLowerCase() === spec.name.toLowerCase());
    if (existing && !window.confirm(`Replace the template "${existing.name}"?`)) return;
    agentError.value = '';
    try {
      const saved = existing
        ? await api.patchTemplate(existing.id, spec)
        : await api.createTemplate(spec);
      if (agentForm.value && !agentForm.value.id) agentForm.value.template = saved.id;
      await loadAgents();
      notice.value = `Saved template "${saved.name}".`;
    } catch (err) {
      fail(err, agentError);
    }
  }

  async function removeTemplate(tpl) {
    if (!canWrite.value) return;
    if (!window.confirm(`Delete the template "${tpl.name}"? Agents made from it are not affected.`)) return;
    try {
      await api.deleteTemplate(tpl.id);
      if (agentForm.value && agentForm.value.template === tpl.id) agentForm.value.template = '';
      await loadAgents();
    } catch (err) {
      fail(err, agentError);
    }
  }

  // --- system prompts -----------------------------------------------------
  //
  // A prompt is the protocol text every agent is given — how the room works,
  // how to respond — saved in place of the one built in. An agent names one
  // by id and reads it afresh each turn, so editing a prompt changes every
  // agent using it without touching their records.

  const promptName = (id) => promptLabel(id, prompts.value);

  function newPrompt() {
    if (!canWrite.value) return;
    promptError.value = '';
    promptForm.value = blankPrompt(defaultPrompt.value);
  }

  function editPrompt(p) {
    if (!canWrite.value) return;
    promptError.value = '';
    promptForm.value = promptFormFor(p);
  }

  function cancelPromptForm() {
    promptForm.value = null;
    promptError.value = '';
  }

  async function savePrompt() {
    const form = promptForm.value;
    if (!form || !canWrite.value || busy.value) return;
    const spec = promptSpecFrom(form);
    if (!spec.name || !spec.text.trim()) return;
    promptError.value = '';
    try {
      const saved = form.id
        ? await api.patchPrompt(form.id, spec)
        : await api.createPrompt(spec);
      promptForm.value = null;
      // A prompt saved while the agent form is open is almost always the
      // one the agent is meant to use.
      if (agentForm.value && !form.id) agentForm.value.prompt = saved.id;
      await loadAgents();
      notice.value = `Saved prompt "${saved.name}".`;
    } catch (err) {
      fail(err, promptError);
    }
  }

  async function removePrompt(p) {
    if (!canWrite.value) return;
    const users = agents.value.filter((a) => a.agent.prompt === p.id).length;
    const warning = users
      ? ` ${users} agent(s) use it and will fall back to the built-in prompt.`
      : '';
    if (!window.confirm(`Delete the prompt "${p.name}"?${warning}`)) return;
    try {
      await api.deletePrompt(p.id);
      if (agentForm.value && agentForm.value.prompt === p.id) agentForm.value.prompt = '';
      if (promptForm.value && promptForm.value.id === p.id) promptForm.value = null;
      await loadAgents();
    } catch (err) {
      fail(err, promptError);
    }
  }

  // --- nodes --------------------------------------------------------------
  //
  // A node's own settings: so far, the context window every agent on it asks
  // Ollama for. The node itself writes the setting, at the request of
  // whichever node serves this page, exactly as a model load is carried; the
  // answer is that node's record as it now stands, which replaces our copy so
  // the change shows under the click rather than at the next cluster poll.

  const contextDrafts = ref({}); // node id → the field's text while it is being edited
  const nodeBusy = ref(''); // node id while its save is in flight
  const nodeError = ref('');

  // contextValue is what a node's field shows: the draft while one is being
  // typed, otherwise the record's setting, with zero shown as empty — the
  // placeholder says that means Ollama's default.
  const contextValue = (n) => {
    if (n.id in contextDrafts.value) return contextDrafts.value[n.id];
    return n.context_size ? String(n.context_size) : '';
  };
  const setContextDraft = (n, text) => {
    contextDrafts.value = { ...contextDrafts.value, [n.id]: text };
  };
  // contextChanged is whether saving would change anything, so the button is
  // live only when there is something to save.
  const contextChanged = (n) =>
    n.id in contextDrafts.value && Number(contextDrafts.value[n.id] || 0) !== (n.context_size || 0);
  function resetContextDraft(n) {
    const drafts = { ...contextDrafts.value };
    delete drafts[n.id];
    contextDrafts.value = drafts;
  }

  async function saveContextSize(n) {
    if (!canWrite.value || nodeBusy.value) return;
    const size = Number(contextValue(n) || 0);
    if (!Number.isInteger(size) || size < 0) {
      nodeError.value = 'The context size is a whole number of tokens.';
      return;
    }
    nodeBusy.value = n.id;
    nodeError.value = '';
    try {
      const res = await api.patchNode(n.id, { context_size: size });
      if (res && res.node) {
        // The self flag is ours to set, not theirs.
        nodes.value = nodes.value.map((x) => (x.id === res.node.id ? { ...res.node, self: x.self } : x));
      }
      resetContextDraft(n);
      notice.value = size
        ? `Agents on ${n.name} now ask for ${size.toLocaleString()} tokens of context.`
        : `Agents on ${n.name} now leave the context size to Ollama.`;
    } catch (err) {
      fail(err, nodeError);
    } finally {
      nodeBusy.value = '';
    }
  }

  return {
    agents, agentForm, agentError, loadAgents, watch, unwatch, closeForms,
    modelChoices, modelsForHome, roomChoicesFor, agentMoving,
    newAgent, editAgent, cancelAgentForm, saveAgent, setAgentEnabled, setAgentRoom, removeAgent,
    templates, templateModelMissing, applyTemplate, useTemplate, saveTemplate, removeTemplate,
    prompts, placeholders, promptForm, promptError, promptName,
    newPrompt, editPrompt, cancelPromptForm, savePrompt, removePrompt,
    nodeBusy, nodeError, contextValue, setContextDraft, contextChanged, resetContextDraft, saveContextSize,
  };
}
