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

test('an agent in no room is labelled as such, whatever its node reports', async () => {
  const { stateLabel } = await moduleFrom('agents.js');
  assert.equal(stateLabel({ agent: { room: '', enabled: true }, state: 'stopped' }), 'no room');
  assert.equal(stateLabel({ agent: { room: '', enabled: true }, state: 'remote' }), 'no room');
  assert.equal(stateLabel({ agent: { room: '', enabled: false }, state: 'stopped' }), 'off');
  assert.equal(stateLabel({ agent: { room: 'r', enabled: true }, state: 'stopped' }), 'starting');
  assert.equal(stateLabel({ agent: { room: 'r', enabled: true }, state: 'idle' }), 'listening');
});
