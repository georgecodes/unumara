// Exercise the actual setup and stream callbacks with the bundled Vue runtime.
// No browser layout is simulated: this guards reactive updates to the log and
// the wiring between the chat view and the settings view.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import vm from 'node:vm';
import { test } from 'node:test';

const read = (name) => readFile(new URL(`web/${name}`, import.meta.url), 'utf8');
const moduleFrom = async (name) => import(`data:text/javascript;base64,${Buffer.from(await read(name)).toString('base64')}`);
// The app body and the settings composable are run unmodified inside the
// context, with their imports and exports stripped: what they import is
// provided as context globals above them.
const inline = (src) => src.replace(/^import[\s\S]*?;\n/gm, '').replace(/^export /gm, '');

const message = (seq) => ({ node: 'a', seq, stamp: { wall: seq, logical: 0, node: 'a' }, text: `message ${seq}` });

// boot runs setup() against a fake API and returns what the template sees,
// plus the stream handlers and a record of the timers asked for.
async function boot(api) {
  let setup;
  let handlers;
  const timers = { set: [], cleared: [] };
  const context = vm.createContext({
    ...await moduleFrom('log.js'),
    ...await moduleFrom('agents.js'),
    api,
    ApiError: class extends Error {},
    session: { name: '', token: '', observing: false, setObserving() {} },
    openStream: (_room, _after, callbacks) => { handlers = callbacks; return { close() {} }; },
    window: { addEventListener() {} },
    setInterval: (fn) => { timers.set.push(fn); return timers.set.length; },
    clearInterval: (id) => { timers.cleared.push(id); },
  });
  vm.runInContext(await read('vue.global.prod.js'), context);
  context.document = { title: 'Chat', hidden: false, addEventListener() {} };
  context.Vue = {
    ...context.Vue,
    createApp: (options) => { setup = options.setup; return { mount() {} }; },
    onBeforeUnmount() {},
  };
  vm.runInContext(inline(await read('settings.js')), context);
  vm.runInContext(inline(await read('app.js')), context);
  const view = setup();
  return { view, handlers: () => handlers, timers, context };
}

test('stream inserts and scrollback update the rendered log immediately', async () => {
  const snapshot = {
    room: { id: 'room', state: 'open' }, messages: [message(2)],
    arrived: 2, oldest: '2.0.a', more: true, participants: [],
  };
  const { view, handlers, context } = await boot({
    room: async () => snapshot,
    messages: async () => ({ messages: [message(1)], oldest: '1.0.a', more: false }),
  });
  view.observing.value = true;
  await view.openRoom('room');
  let rendered;
  let renders = 0;
  const effect = context.Vue.effect(() => {
    rendered = Array.from(view.messages.value, (m) => m.text);
    renders++;
  });
  assert.deepEqual(rendered, ['message 2']);
  handlers().onMessage(message(3), 3);
  assert.deepEqual(rendered, ['message 2', 'message 3']);
  const afterInsert = renders;
  handlers().onMessage(message(3), 3);
  assert.equal(renders, afterInsert, 'duplicate delivery must not change the log');
  await view.loadOlder();
  assert.deepEqual(rendered, ['message 1', 'message 2', 'message 3']);
  view.stopObserving();
  assert.deepEqual(rendered, []);
  context.Vue.stop(effect);
});

// Agents are polled only while something shows them: the settings view, or a
// room's agents panel. Opening either starts the poll, and it stops only when
// neither is showing.
test('the settings view polls agents while open and the room keeps its place', async () => {
  const agents = [
    { agent: { id: 'a1', name: 'marina', room: '', enabled: true, home: 'n1', model: 'm' }, state: 'stopped', turns: 0 },
    { agent: { id: 'a2', name: 'keeper', room: 'study', enabled: true, home: 'n1', model: 'm' }, state: 'remote', turns: 0 },
    { agent: { id: 'a3', name: 'ada', room: 'room', enabled: false, home: 'n1', model: 'm' }, state: 'stopped', turns: 0 },
  ];
  let reads = 0;
  const { view, timers } = await boot({
    room: async () => ({ room: { id: 'room', state: 'open' }, messages: [], arrived: 0, oldest: '', more: false, participants: [] }),
    agents: async () => { reads++; return { agents }; },
    templates: async () => ({ templates: [] }),
    prompts: async () => ({ prompts: [], default: '', placeholders: [] }),
  });
  view.observing.value = true;
  await view.openRoom('room');
  view.rooms.value.push({ id: 'study', name: 'study', state: 'open', created_by: 'n1' });
  assert.equal(view.view.value, 'room');

  view.openSettings('templates');
  assert.equal(view.view.value, 'settings');
  assert.equal(view.settingsTab.value, 'templates');
  await new Promise((r) => setImmediate(r));
  assert.equal(reads, 1, 'opening settings reads the agents at once');
  const polls = timers.set.length;
  assert.ok(polls >= 1, 'and keeps polling');

  // The room's panel asks for the same poll; closing settings does not stop
  // it while the panel is still showing.
  view.toggleAgents();
  assert.equal(timers.set.length, polls, 'one poll serves both views');
  view.closeSettings();
  assert.equal(view.view.value, 'room');
  assert.equal(view.roomID.value, 'room', 'the room underneath is untouched');
  assert.equal(timers.cleared.length, 0, 'the panel still shows agents');
  view.toggleAgents();
  assert.equal(timers.cleared.length, 1, 'nothing shows agents, so polling stops');

  // The room panel sees only its own agents, and offers the rest grouped by
  // whether seating them would take them from another room.
  // Values made inside the context have that realm's prototypes, so they are
  // compared as plain data.
  const plain = (v) => JSON.parse(JSON.stringify(v));
  assert.deepEqual(Array.from(view.agentsInRoom.value, (a) => a.agent.id), ['a3']);
  assert.deepEqual(plain(view.agentChoicesForRoom.value), {
    free: [{ id: 'a1', label: 'marina' }],
    elsewhere: [{ id: 'a2', label: 'keeper — from study' }],
  });
});

// A node's context size is saved through the node that owns it; the answer is
// that node's record, which replaces our copy so the change shows at once.
test('the nodes tab saves a context size and shows the record that came back', async () => {
  const nodes = [
    { id: 'n1', name: 'studio', self: true, models: ['m'], loaded: [], schema: 10 },
    { id: 'n2', name: 'barn', models: ['m'], loaded: [], schema: 10, context_size: 8192 },
  ];
  // Patches are made inside the context and so carry that realm's
  // prototypes; they are recorded as plain data to be compared.
  const patches = [];
  const { view } = await boot({
    cluster: async () => ({ node: { node_id: 'n1', name: 'studio' }, nodes, hosts_agents: true }),
    rooms: async () => ({ rooms: [] }),
    patchNode: async (id, patch) => {
      patches.push(JSON.parse(JSON.stringify([id, patch])));
      return { node: { id, name: 'barn', models: ['m'], loaded: [], schema: 10, context_size: patch.context_size || undefined } };
    },
  });
  view.joined.value = true;
  await view.loadCluster();
  const [studio, barn] = view.nodes.value;
  assert.equal(view.contextValue(studio), '', 'a node leaving the size to Ollama shows an empty field');
  assert.equal(view.contextValue(barn), '8192');
  assert.equal(view.contextChanged(barn), false, 'nothing to save until the field is edited');

  view.setContextDraft(barn, '32768');
  assert.equal(view.contextValue(barn), '32768');
  assert.equal(view.contextChanged(barn), true);
  await view.saveContextSize(barn);
  assert.deepEqual(patches, [['n2', { context_size: 32768 }]]);
  assert.equal(view.nodes.value[1].context_size, 32768, 'the record that came back replaces ours');
  assert.equal(view.nodes.value[1].self, undefined, 'and the self flag stays ours to set');
  assert.equal(view.contextChanged(view.nodes.value[1]), false, 'the draft is cleared once saved');
  assert.match(view.notice.value, /32,768|32768/);

  // Clearing the field hands the choice back to Ollama: a zero is sent, and
  // the field reads as empty again.
  view.setContextDraft(view.nodes.value[1], '');
  await view.saveContextSize(view.nodes.value[1]);
  assert.deepEqual(patches[1], ['n2', { context_size: 0 }]);
  assert.equal(view.contextValue(view.nodes.value[1]), '');

  // A fraction is refused here, before anything is sent.
  view.setContextDraft(view.nodes.value[1], '12.5');
  await view.saveContextSize(view.nodes.value[1]);
  assert.equal(patches.length, 2);
  assert.match(view.nodeError.value, /whole number/);
});

test('an agent in no room is labelled as such, whatever its node reports', async () => {
  const { stateLabel } = await moduleFrom('agents.js');
  assert.equal(stateLabel({ agent: { room: '', enabled: true }, state: 'stopped' }), 'no room');
  assert.equal(stateLabel({ agent: { room: '', enabled: true }, state: 'remote' }), 'no room');
  assert.equal(stateLabel({ agent: { room: '', enabled: false }, state: 'stopped' }), 'off');
  assert.equal(stateLabel({ agent: { room: 'r', enabled: true }, state: 'stopped' }), 'starting');
  assert.equal(stateLabel({ agent: { room: 'r', enabled: true }, state: 'idle' }), 'listening');
});
