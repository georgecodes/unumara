// Exercise the actual setup and stream callbacks with the bundled Vue runtime.
// No browser layout is simulated: this guards reactive updates to the log.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import vm from 'node:vm';
import { test } from 'node:test';

const read = (name) => readFile(new URL(`web/${name}`, import.meta.url), 'utf8');
const moduleFrom = async (name) => import(`data:text/javascript;base64,${Buffer.from(await read(name)).toString('base64')}`);

test('stream inserts and scrollback update the rendered log immediately', async () => {
  let setup;
  let handlers;
  const message = (seq) => ({ node: 'a', seq, stamp: { wall: seq, logical: 0, node: 'a' }, text: `message ${seq}` });
  const snapshot = {
    room: { id: 'room', state: 'open' }, messages: [message(2)],
    arrived: 2, oldest: '2.0.a', more: true, participants: [],
  };
  const context = vm.createContext({
    ...await moduleFrom('log.js'),
    ...await moduleFrom('agents.js'),
    api: {
      room: async () => snapshot,
      messages: async () => ({ messages: [message(1)], oldest: '1.0.a', more: false }),
    },
    ApiError: class extends Error {},
    session: { name: '', token: '', observing: false, setObserving() {} },
    openStream: (_room, _after, callbacks) => { handlers = callbacks; return { close() {} }; },
    window: { addEventListener() {} },
    setInterval: () => 1,
    clearInterval() {},
  });
  vm.runInContext(await read('vue.global.prod.js'), context);
  context.document = { title: 'Chat', hidden: false, addEventListener() {} };
  context.Vue = {
    ...context.Vue,
    createApp: (options) => { setup = options.setup; return { mount() {} }; },
    onBeforeUnmount() {},
  };
  // Provide the module dependencies above; execute the unmodified app body.
  vm.runInContext((await read('app.js')).replace(/^import[\s\S]*?;\n/gm, ''), context);
  const view = setup();
  view.observing.value = true;
  await view.openRoom('room');
  let rendered;
  let renders = 0;
  const effect = context.Vue.effect(() => {
    rendered = Array.from(view.messages.value, (m) => m.text);
    renders++;
  });
  assert.deepEqual(rendered, ['message 2']);
  handlers.onMessage(message(3), 3);
  assert.deepEqual(rendered, ['message 2', 'message 3']);
  const afterInsert = renders;
  handlers.onMessage(message(3), 3);
  assert.equal(renders, afterInsert, 'duplicate delivery must not change the log');
  await view.loadOlder();
  assert.deepEqual(rendered, ['message 1', 'message 2', 'message 3']);
  view.stopObserving();
  assert.deepEqual(rendered, []);
  context.Vue.stop(effect);
});
