// The web client. Vue 3 from the vendored global build, logic in ES modules,
// no build step: the whole thing is served by the node that holds the room.

import { api, ApiError, session } from './api.js';
import { MessageLog, segments, formatTime, stampToCursor } from './log.js';
import { openStream } from './stream.js';
import {
  MODES, blankAgent, formFor, specFrom, stateLabel, modelsByNode, inMemory, modelSummary,
  fillFromTemplate, templateSpecFrom,
  blankPrompt, promptFormFor, promptSpecFrom, promptLabel,
} from './agents.js';

const { createApp, ref, reactive, computed, nextTick, onBeforeUnmount } = Vue;

// How often to refresh presence. Comfortably inside the server's TTL so an
// idle tab does not drop out of the room.
const PRESENCE_MS = 30_000;
// How often to re-read the cluster view. Node records and link health arrive
// by replication, not through the room's event stream, so this is a poll.
const CLUSTER_MS = 15_000;
// How often to re-read agent status while the panel is open. Live state is not
// replicated — it changes every few seconds and only a watching operator cares
// — so it is polled rather than pushed.
const AGENTS_MS = 3_000;
const BASE_TITLE = document.title;

createApp({
  setup() {
    const name = ref(session.name);
    const joined = ref(false);
    // Observing is a third state, not a flavour of being joined: there is no
    // session, no name and no presence, so the agents are not told anybody is
    // there. Everything an observer needs to read is unauthenticated.
    const observing = ref(session.observing);
    const busy = ref(false);
    const error = ref('');
    const notice = ref('');

    const node = ref({ node_id: '', name: '' });
    const nodes = ref([]);
    const links = ref([]);
    const rooms = ref([]);
    const roomID = ref('');
    const room = ref(null);
    const participants = ref([]);
    const status = ref('offline');

    // Mutate through the proxy so inserts, scrollback and clears notify Vue
    // even when the array itself keeps the same identity.
    const log = reactive(new MessageLog());
    const messages = ref(log.items);
    // Where the event stream should resume from: this node's arrival number,
    // not a message stamp. A message replicated late has an old stamp but a
    // fresh arrival, so resuming by stamp would skip it entirely.
    let streamFrom = 0;
    // Scrollback. A snapshot is the newest page only; oldestCursor is the
    // stamp of the oldest line held and hasOlder whether the log goes on
    // before it. Scrolling to the top fetches the page before that cursor.
    let oldestCursor = '';
    const hasOlder = ref(false);
    const loadingOlder = ref(false);
    const draft = ref('');
    // What each agent in the room is composing right now, keyed by agent id.
    // A draft is tentative: it is shown below the log and replaced by the
    // real message when that arrives, so nothing here is ever a message and
    // nothing in the log is ever a draft. It is never persisted, so a stale
    // one — the stream dropped mid-reply — is swept after DRAFT_TTL_MS.
    const composing = ref([]);
    let draftTimer = null;
    const logEl = ref(null);
    const draftEl = ref(null);

    const suggestions = ref([]);
    const suggestIndex = ref(0);

    const agents = ref([]);
    const showAgents = ref(false);
    const agentForm = ref(null);
    const agentError = ref('');
    const hostsAgents = ref(false);
    const templates = ref([]);
    const prompts = ref([]);
    const defaultPrompt = ref('');
    const placeholders = ref([]);
    const promptForm = ref(null);
    const promptError = ref('');

    const showNewRoom = ref(false);
    const newRoomName = ref('');
    const newRoomTopic = ref('');
    const showRoomMenu = ref(false);

    let stream = null;
    let presenceTimer = null;
    let clusterTimer = null;
    let agentTimer = null;
    let unread = 0;

    // --- identity helpers ---------------------------------------------------

    // A name may be shown qualified as "alice@barn" when two nodes share it,
    // so "is this me" has to allow for either spelling.
    const isMe = (who) => {
      if (!who || !name.value) return false;
      const mine = name.value.toLowerCase();
      const theirs = who.toLowerCase();
      return theirs === mine || theirs === `${mine}@${node.value.name.toLowerCase()}`;
    };
    const mentionsMe = (m) => (m.mentions || []).some(isMe);
    const isAgent = (m) => m.author_kind === 'agent';
    const nodeName = (id) => (nodes.value.find((n) => n.id === id) || {}).name || id;

    // A node is reachable if it is us, or if some link to it is connected.
    // Showing this matters: without it a quiet room looks the same whether
    // nobody is talking or the cluster has come apart.
    const nodeLink = (id) => links.value.find((l) => l.node === id);

    // A node running a different build is the likeliest cause of behaviour
    // that otherwise makes no sense, so it is called out rather than left to
    // be deduced.
    const ourSchema = computed(() => {
      const self = nodes.value.find((n) => n.self);
      return self ? self.schema : 0;
    });
    // A missing schema is not "unknown, leave it alone": it means the node
    // predates reporting one, which is the widest skew there is.
    const nodeSkewed = (n) =>
      !n.self && !!ourSchema.value && (n.schema || 0) !== ourSchema.value;
    const anySkew = computed(() => nodes.value.some(nodeSkewed));

    // A link carrying the cluster key in the clear is worth seeing, not just
    // logging once on the machine that noticed.
    const anyPlaintextLink = computed(() =>
      links.value.some((l) => l.connected && !l.secured),
    );
    const nodeState = (n) => {
      if (n.self) return 'self';
      const link = nodeLink(n.id);
      if (!link) return 'unknown';
      return link.connected ? 'linked' : 'offline';
    };

    // --- models in memory ---------------------------------------------------
    //
    // Each node's model list folds out of its row in the cluster panel, with
    // what is in memory marked and a button to load or drop each. Loading is
    // done by the node that has the model, so a click here works for any
    // machine in the cluster and fails plainly if that machine is unreachable.

    const openModels = ref({}); // node id → true while its models are shown
    const modelBusy = ref(''); // "node/model" while a load or unload is in flight
    const modelError = ref('');
    const toggleModels = (id) => {
      openModels.value = { ...openModels.value, [id]: !openModels.value[id] };
    };
    const showingModels = (id) => !!openModels.value[id];
    const modelKey = (n, m) => `${n.id}/${m}`;
    const nodeFor = (id) => nodes.value.find((n) => n.id === id);
    const modelInMemory = (nodeID, model) => inMemory(nodeFor(nodeID), model);

    async function setLoaded(n, model, load) {
      modelBusy.value = modelKey(n, model);
      modelError.value = '';
      try {
        const res = load ? await api.loadModel(n.id, model) : await api.unloadModel(n.id, model);
        // The answer is that node's record as it stands now. Taking it here,
        // rather than waiting for the next poll, is what makes the badge
        // change under the click. The self flag is ours to set, not theirs.
        if (res && res.node) {
          nodes.value = nodes.value.map((x) => (x.id === res.node.id ? { ...res.node, self: x.self } : x));
        }
      } catch (err) {
        if (err instanceof ApiError && err.expired) handle(err);
        else modelError.value = err.message || String(err);
      } finally {
        modelBusy.value = '';
      }
    }

    // Anything that writes needs a session. Observing has none, so the whole
    // write surface is off rather than failing with a 401 when touched.
    const canWrite = computed(() => joined.value && !observing.value);
    const canPost = computed(() => canWrite.value && room.value && room.value.state === 'open');
    const inRoom = computed(() => joined.value || observing.value);
    // Two rooms can share a name — a room renamed on one node and recreated
    // on another, say — so where that happens each is labelled with the node
    // that made it rather than showing two identical entries.
    const roomList = computed(() => {
      // A deleted room arrives as a record in the 'deleted' state — a
      // tombstone, kept so that no peer resurrects it — and is not a room to
      // show.
      const list = rooms.value
        .filter((r) => r.state !== 'deleted')
        .sort((a, b) => a.name.localeCompare(b.name));
      const counts = {};
      for (const r of list) {
        const key = r.name.toLowerCase();
        counts[key] = (counts[key] || 0) + 1;
      }
      return list.map((r) => ({
        ...r,
        ambiguous: counts[r.name.toLowerCase()] > 1,
        madeBy: nodeName(r.created_by),
      }));
    });

    // --- errors -------------------------------------------------------------

    // Any expired session lands here, wherever it was noticed, so there is one
    // recovery path rather than one per call site.
    function handle(err) {
      if (err instanceof ApiError && err.expired) {
        teardown();
        session.forget();
        joined.value = false;
        error.value = 'Your session expired. Join again to carry on.';
        return;
      }
      error.value = err.message || String(err);
    }

    // --- unread badge -------------------------------------------------------

    function bumpUnread(m) {
      if (!document.hidden || isMe(m.author) || !mentionsMe(m)) return;
      unread += 1;
      document.title = `(${unread}) ${BASE_TITLE}`;
    }
    document.addEventListener('visibilitychange', () => {
      if (document.hidden) return;
      unread = 0;
      document.title = BASE_TITLE;
    });

    // --- joining ------------------------------------------------------------

    async function join() {
      if (!name.value || busy.value) return;
      busy.value = true;
      error.value = '';
      try {
        const res = await api.openSession(name.value);
        session.setObserving(false);
        observing.value = false;
        session.save(res.name, res.token);
        name.value = res.name;
        node.value = res.node;
        rooms.value = res.rooms || [];
        joined.value = true;
        await loadCluster();
        clusterTimer = setInterval(loadCluster, CLUSTER_MS);
        // openRoom starts the presence timer; nothing to do here.
        await openRoom(rooms.value[0] ? rooms.value[0].id : '');
      } catch (err) {
        handle(err);
      } finally {
        busy.value = false;
      }
    }

    // observe enters a room without joining it: no session is claimed, so
    // nothing is recorded and nothing is announced.
    async function observe() {
      if (busy.value) return;
      busy.value = true;
      error.value = '';
      try {
        session.forget();
        session.setObserving(true);
        observing.value = true;
        joined.value = false;
        await loadCluster();
        clusterTimer = setInterval(loadCluster, CLUSTER_MS);
        await openRoom(rooms.value[0] ? rooms.value[0].id : '');
      } catch (err) {
        handle(err);
      } finally {
        busy.value = false;
      }
    }

    // stopObserving returns to the join screen so a name can be claimed.
    function stopObserving() {
      if (clusterTimer) clearInterval(clusterTimer);
      clusterTimer = null;
      teardown();
      session.setObserving(false);
      observing.value = false;
      room.value = null;
      roomID.value = '';
      log.clear();
      messages.value = log.items;
      error.value = '';
      showAgents.value = false;
    }

    async function leave() {
      if (clusterTimer) clearInterval(clusterTimer);
      clusterTimer = null;
      if (agentTimer) clearInterval(agentTimer);
      agentTimer = null;
      showAgents.value = false;
      if (observing.value) {
        stopObserving();
        return;
      }
      teardown();
      try {
        await api.closeSession();
      } catch {
        // Already gone or expired; nothing to do.
      }
      session.forget();
      joined.value = false;
      room.value = null;
      roomID.value = '';
      log.clear();
      error.value = '';
    }

    function teardown() {
      if (stream) stream.close();
      stream = null;
      if (draftTimer) clearInterval(draftTimer);
      draftTimer = null;
      composing.value = [];
      if (presenceTimer) clearInterval(presenceTimer);
      presenceTimer = null;
      status.value = 'offline';
      suggestions.value = [];
    }

    async function keepPresence() {
      // An observer has no presence to keep, which is the entire point.
      if (!roomID.value || !canWrite.value) return;
      try {
        await api.join(roomID.value);
      } catch (err) {
        handle(err);
      }
    }

    async function loadCluster() {
      try {
        const res = await api.cluster();
        node.value = res.node;
        nodes.value = res.nodes || [];
        links.value = res.links || [];
        hostsAgents.value = !!res.hosts_agents;
        // A room created on another node reaches us by replication rather than
        // through this room's event stream, so the list is refreshed here too.
        const list = await api.rooms();
        rooms.value = list.rooms || [];
      } catch (err) {
        handle(err);
      }
    }

    // --- rooms --------------------------------------------------------------

    async function openRoom(id) {
      if (!id) {
        room.value = null;
        roomID.value = '';
        return;
      }
      teardown();
      roomID.value = id;
      log.clear();
      streamFrom = 0;
      oldestCursor = '';
      hasOlder.value = false;
      messages.value = log.items;
      error.value = '';

      try {
        // Joining returns the same shape as a plain read, so entering a room
        // and rendering it are one request. Observing takes the read, which
        // registers nothing.
        applySnapshot(observing.value ? await api.room(id) : await api.join(id));
        connect();
        if (canWrite.value) {
          presenceTimer = setInterval(keepPresence, PRESENCE_MS);
        }
        scrollToBottom();
        fillViewport();
        if (canWrite.value) focusDraft();
      } catch (err) {
        handle(err);
      }
    }

    // applySnapshot renders a room from cold. The log must be empty when it is
    // called: the snapshot is the newest page, and its oldest cursor is only
    // where scrollback starts if nothing older is already held.
    function applySnapshot(snap) {
      room.value = snap.room;
      participants.value = snap.participants || [];
      log.addAll(snap.messages);
      messages.value = log.items;
      streamFrom = snap.arrived || 0;
      oldestCursor = snap.oldest || '';
      hasOlder.value = !!snap.more;
      // Keep the room list in step: its state may have changed since we last
      // listed, and the room may be one we had not seen at all.
      const i = rooms.value.findIndex((r) => r.id === snap.room.id);
      if (i >= 0) rooms.value[i] = snap.room;
      else rooms.value.push(snap.room);
    }

    // --- scrollback -----------------------------------------------------------

    // How close to the top the reader has to get before the page before this
    // one is fetched. Generous, so it is usually there before they arrive.
    const SCROLLBACK_PX = 240;

    function onLogScroll() {
      const el = logEl.value;
      if (el && el.scrollTop < SCROLLBACK_PX && hasOlder.value) loadOlder();
    }

    // loadOlder prepends the page before the oldest line held. The log keeps
    // stamp order on insert, so prepending is just adding; the work is keeping
    // the line the reader is looking at where it is while content grows above
    // it, which is done by hand because the browser's own scroll anchoring is
    // turned off for the log (see style.css) — the two would fight.
    async function loadOlder() {
      const id = roomID.value;
      if (!id || !hasOlder.value || loadingOlder.value) return;
      loadingOlder.value = true;
      try {
        const page = await api.messages(id, { before: oldestCursor });
        // The reader may have moved rooms while this was in flight; openRoom
        // has already reset the cursor, so this page belongs to nobody.
        if (roomID.value !== id) return;
        oldestCursor = page.oldest || oldestCursor;
        hasOlder.value = !!page.more;
        const el = logEl.value;
        const heightBefore = el ? el.scrollHeight : 0;
        if (log.addAll(page.messages)) {
          messages.value = log.items;
          await nextTick();
          if (el) el.scrollTop += el.scrollHeight - heightBefore;
        }
      } catch (err) {
        handle(err);
      } finally {
        loadingOlder.value = false;
      }
      fillViewport();
    }

    // fillViewport keeps loading while the log is shorter than its box, since a
    // reader cannot scroll up into what does not yet overflow.
    function fillViewport() {
      nextTick(() => {
        const el = logEl.value;
        if (el && hasOlder.value && el.scrollHeight <= el.clientHeight) loadOlder();
      });
    }

    // --- drafts ---------------------------------------------------------------

    // An agent's draft that has not changed for this long is abandoned: the
    // retraction was lost with the stream, or its node has gone. Large models
    // can pause between tokens, so this is generous.
    const DRAFT_TTL_MS = 60_000;

    function dropDraft(agentID) {
      const i = composing.value.findIndex((d) => d.agent_id === agentID);
      if (i >= 0) composing.value.splice(i, 1);
    }

    function onDraft(d) {
      if (!d || !d.agent_id || d.room !== roomID.value) return;
      if (!d.text) {
        dropDraft(d.agent_id);
        return;
      }
      const entry = { agent_id: d.agent_id, author: d.author, text: d.text, at: Date.now() };
      const i = composing.value.findIndex((x) => x.agent_id === d.agent_id);
      if (i >= 0) composing.value[i] = entry;
      else composing.value.push(entry);
      scrollToBottom();
    }

    function sweepDrafts() {
      const cutoff = Date.now() - DRAFT_TTL_MS;
      composing.value = composing.value.filter((d) => d.at > cutoff);
    }

    function connect() {
      composing.value = [];
      if (draftTimer) clearInterval(draftTimer);
      draftTimer = setInterval(sweepDrafts, 5000);
      stream = openStream(roomID.value, streamFrom, {
        onMessage(message, arrived) {
          // Track the position even for a message already held: the point of
          // resuming is not to re-read what we have.
          if (arrived) streamFrom = Math.max(streamFrom, arrived);
          // The message an agent was composing has arrived, or at least a
          // message from it has; either way the draft is no longer current.
          if (message.agent_id) dropDraft(message.agent_id);
          if (!log.add(message)) return;
          messages.value = log.items;
          bumpUnread(message);
          scrollToBottom();
        },
        onDraft,
        onPresence(people) {
          participants.value = people;
          if (suggestions.value.length) updateSuggestions();
        },
        onRoom(info) {
          if (!info) return;
          if (info.state === 'deleted') {
            dropRoom(info.id, 'This room was deleted.');
            return;
          }
          if (info.id === roomID.value) room.value = info;
          const i = rooms.value.findIndex((r) => r.id === info.id);
          if (i >= 0) rooms.value[i] = info;
          else rooms.value.push(info);
        },
        onResync() {
          notice.value = 'Reconnected after falling behind; reloading the room.';
          reload();
        },
        onStatus(next) {
          // Whatever was being composed when the connection dropped is
          // unknowable now; the message, if there was one, is replayed.
          if (next !== 'live') composing.value = [];
          status.value = next;
        },
      });
    }

    // reload re-reads the room from cold. Used after a resync, where the
    // client cannot know what it missed.
    async function reload() {
      const id = roomID.value;
      if (!id) return;
      teardown();
      log.clear();
      streamFrom = 0;
      oldestCursor = '';
      hasOlder.value = false;
      try {
        applySnapshot(await api.room(id));
        messages.value = log.items;
        connect();
        if (canWrite.value) {
          presenceTimer = setInterval(keepPresence, PRESENCE_MS);
        }
      } catch (err) {
        handle(err);
      }
    }

    async function createRoom() {
      const roomName = newRoomName.value.trim();
      if (!roomName || busy.value || !canWrite.value) return;
      busy.value = true;
      try {
        const created = await api.createRoom(roomName, newRoomTopic.value.trim());
        rooms.value.push(created);
        showNewRoom.value = false;
        newRoomName.value = '';
        newRoomTopic.value = '';
        await openRoom(created.id);
      } catch (err) {
        handle(err);
      } finally {
        busy.value = false;
      }
    }

    async function setState(state) {
      showRoomMenu.value = false;
      if (!room.value || !canWrite.value) return;
      try {
        room.value = await api.patchRoom(roomID.value, { state });
      } catch (err) {
        handle(err);
      }
    }

    // dropRoom forgets a room that no longer exists, whether we deleted it or
    // heard of its deletion, and moves out of it if we were in it.
    function dropRoom(id, why) {
      rooms.value = rooms.value.filter((r) => r.id !== id);
      if (id !== roomID.value) return;
      if (why) notice.value = why;
      const next = roomList.value.find((r) => r.id !== id);
      openRoom(next ? next.id : '');
    }

    async function deleteRoom() {
      showRoomMenu.value = false;
      if (!room.value || !canWrite.value || busy.value) return;
      const id = roomID.value;
      const roomName = room.value.name;
      busy.value = true;
      try {
        // The agents go with the room, on every node, so say how many before
        // asking. The list is read fresh: the panel's copy is only kept
        // current while it is open.
        const res = await api.agents();
        const count = (res.agents || []).filter((a) => a.agent.room === id).length;
        const agentsNote = count
          ? ` The ${count === 1 ? 'agent' : `${count} agents`} in it will be deleted too.`
          : '';
        const ok = window.confirm(
          `Delete the room "${roomName}" on every node?${agentsNote} Its messages are destroyed with it. This cannot be undone.`,
        );
        if (!ok) return;
        await api.deleteRoom(id);
        dropRoom(id, `Deleted "${roomName}".`);
      } catch (err) {
        handle(err);
      } finally {
        busy.value = false;
      }
    }

    // --- composing ----------------------------------------------------------

    async function send() {
      const text = draft.value.trim();
      if (!text || busy.value || !canPost.value) return;
      draft.value = '';
      suggestions.value = [];
      busy.value = true;
      try {
        // "/me waves at @bob" posts an action instead of a message, taking the
        // first mention as its recipient.
        const action = /^\/me\s+(.+)$/s.exec(text);
        if (action) {
          const body = action[1].trim();
          const first = /(?:^|[^A-Za-z0-9_.@-])@([A-Za-z0-9_.-]{1,32}(?:@[A-Za-z0-9_.-]{1,32})?)/.exec(body);
          await api.action(roomID.value, body, first ? first[1].replace(/[.-]+$/, '') : '');
        } else {
          await api.post(roomID.value, text);
        }
      } catch (err) {
        // Put the text back rather than lose what was typed.
        draft.value = text;
        handle(err);
      } finally {
        busy.value = false;
        focusDraft();
      }
    }

    // --- @ autocomplete -----------------------------------------------------

    function mentionPrefix() {
      const el = draftEl.value;
      if (!el) return null;
      const upto = draft.value.slice(0, el.selectionStart);
      const m = /(^|[^A-Za-z0-9_.@-])@([A-Za-z0-9_.-]*)$/.exec(upto);
      return m ? { start: upto.length - m[2].length - 1, partial: m[2] } : null;
    }

    function updateSuggestions() {
      const ctx = mentionPrefix();
      if (!ctx) {
        suggestions.value = [];
        return;
      }
      const partial = ctx.partial.toLowerCase();
      suggestions.value = participants.value
        .filter((p) => !isMe(p.name) && p.name.toLowerCase().startsWith(partial))
        .slice(0, 8);
      suggestIndex.value = 0;
    }

    function pickSuggestion(who) {
      const ctx = mentionPrefix();
      const el = draftEl.value;
      if (!ctx || !el) return;
      const before = draft.value.slice(0, ctx.start);
      const after = draft.value.slice(el.selectionStart);
      const insert = `@${who.name}${after.startsWith(' ') ? '' : ' '}`;
      draft.value = before + insert + after;
      suggestions.value = [];
      const caret = before.length + insert.length;
      nextTick(() => {
        el.focus();
        el.setSelectionRange(caret, caret);
      });
    }

    function onDraftKey(e) {
      if (!suggestions.value.length) return;
      const n = suggestions.value.length;
      switch (e.key) {
        case 'ArrowDown':
          suggestIndex.value = (suggestIndex.value + 1) % n;
          break;
        case 'ArrowUp':
          suggestIndex.value = (suggestIndex.value - 1 + n) % n;
          break;
        case 'Tab':
        case 'Enter':
          pickSuggestion(suggestions.value[suggestIndex.value]);
          break;
        case 'Escape':
          suggestions.value = [];
          break;
        default:
          return;
      }
      e.preventDefault();
    }

    function insertMention(who) {
      if (!who || isMe(who) || !canPost.value) return;
      const el = draftEl.value;
      const caret = el ? el.selectionStart : draft.value.length;
      const before = draft.value.slice(0, caret);
      const after = draft.value.slice(caret);
      const pad = before && !/\s$/.test(before) ? ' ' : '';
      const insert = `${pad}@${who} `;
      draft.value = before + insert + after;
      suggestions.value = [];
      nextTick(() => {
        if (!el) return;
        el.focus();
        const at = before.length + insert.length;
        el.setSelectionRange(at, at);
      });
    }

    // --- agents -------------------------------------------------------------

    const modelChoices = computed(() => modelsByNode(nodes.value));
    const agentsInRoom = computed(() =>
      agents.value.filter((a) => !roomID.value || a.agent.room === roomID.value),
    );
    // Which models the chosen home node has. Picking a model from a machine
    // that does not have it would fail only once the agent tried to start, so
    // the form narrows the list instead.
    const modelsForHome = computed(() => {
      const home = agentForm.value && agentForm.value.home;
      const node = modelChoices.value.find((n) => n.id === home);
      return node ? node.models : [];
    });
    // Rooms an agent may be put in. Archived rooms are left out — an archived
    // transcript is finished, and an agent parked in one would sit there
    // doing nothing — except the room the agent is already in, so an edit
    // that touches nothing else is not refused for want of an option.
    const agentRoomChoices = computed(() => {
      const current = agentForm.value && agentForm.value.room;
      return roomList.value.filter((r) => r.state !== 'archived' || r.id === current);
    });
    // Whether the open edit would move the agent, so the form can say what
    // that means before it happens: the agent leaves one room and joins the
    // other, and both rooms see it.
    const agentMoving = computed(() => {
      const form = agentForm.value;
      if (!form || !form.id) return false;
      const live = agents.value.find((a) => a.agent.id === form.id);
      return !!live && live.agent.room !== form.room;
    });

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

    // useTemplate starts a new agent from a saved description.
    function useTemplate(tpl) {
      if (!canWrite.value) return;
      newAgent();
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
        if (err instanceof ApiError && err.expired) handle(err);
        else agentError.value = err.message || String(err);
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
        if (err instanceof ApiError && err.expired) handle(err);
        else agentError.value = err.message || String(err);
      }
    }

    // --- system prompts -----------------------------------------------------
    //
    // A prompt is the protocol text every agent is given — how the room
    // works, how to respond — saved in place of the one built in. An agent
    // names one by id and reads it afresh each turn, so editing a prompt
    // changes every agent using it without touching their records.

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
        if (err instanceof ApiError && err.expired) handle(err);
        else promptError.value = err.message || String(err);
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
        if (err instanceof ApiError && err.expired) handle(err);
        else promptError.value = err.message || String(err);
      }
    }

    function toggleAgents() {
      showAgents.value = !showAgents.value;
      if (!showAgents.value) {
        if (agentTimer) clearInterval(agentTimer);
        agentTimer = null;
        agentForm.value = null;
        promptForm.value = null;
        return;
      }
      loadAgents();
      agentTimer = setInterval(loadAgents, AGENTS_MS);
    }

    function newAgent() {
      if (!canWrite.value) return;
      agentError.value = '';
      // Default to this node, which is the one whose models we can be sure of.
      const self = nodes.value.find((n) => n.self);
      agentForm.value = blankAgent(roomID.value, self ? self.id : node.value.node_id);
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
        if (err instanceof ApiError && err.expired) handle(err);
        else agentError.value = err.message || String(err);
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
        if (err instanceof ApiError && err.expired) handle(err);
        else agentError.value = err.message || String(err);
      }
    }

    async function removeAgent(status) {
      if (!canWrite.value) return;
      if (!window.confirm(`Delete the agent "${status.agent.name}"? Its messages stay in the room.`)) return;
      try {
        await api.deleteAgent(status.agent.id);
        if (agentForm.value && agentForm.value.id === status.agent.id) agentForm.value = null;
        await loadAgents();
      } catch (err) {
        if (err instanceof ApiError && err.expired) handle(err);
        else agentError.value = err.message || String(err);
      }
    }

    // --- view plumbing ------------------------------------------------------

    function scrollToBottom() {
      const el = logEl.value;
      if (!el) return;
      // Leave the view alone if the reader has scrolled up to look at
      // something; jumping them to the end mid-read is maddening.
      const atBottom = el.scrollHeight - el.scrollTop - el.clientHeight < 120;
      nextTick(() => {
        if (atBottom) el.scrollTop = el.scrollHeight;
      });
    }

    const focusDraft = () => nextTick(() => draftEl.value && draftEl.value.focus());

    onBeforeUnmount(() => {
      if (clusterTimer) clearInterval(clusterTimer);
      if (agentTimer) clearInterval(agentTimer);
      teardown();
    });
    window.addEventListener('beforeunload', () => {
      if (joined.value && navigator.sendBeacon) {
        // A best-effort goodbye so the name is released at once rather than
        // lapsing; sendBeacon survives the page going away.
        navigator.sendBeacon(`/api/rooms/${encodeURIComponent(roomID.value)}/leave?token=${session.token}`);
      }
    });

    // Pick up where we left off: a token in hand means rejoin, and a
    // remembered choice to observe means observe.
    if (session.token && session.name) join();
    else if (session.observing) observe();

    return {
      name, joined, observing, inRoom, canWrite, busy, error, notice,
      node, nodes, links, rooms, roomList, roomID, room,
      participants, status, messages, composing, draft, logEl, draftEl, suggestions, suggestIndex,
      hasOlder, loadingOlder, loadOlder, onLogScroll,
      showNewRoom, newRoomName, newRoomTopic, showRoomMenu, canPost,
      join, observe, stopObserving, leave, openRoom, createRoom, setState, deleteRoom, send, reload,
      updateSuggestions, pickSuggestion, onDraftKey, insertMention,
      isMe, mentionsMe, isAgent, nodeName, nodeState, nodeLink,
      segments, formatTime, stampToCursor, loadCluster,
      openModels, modelBusy, modelError, toggleModels, showingModels, modelKey,
      inMemory, modelSummary, modelInMemory, setLoaded,
      agents, agentsInRoom, agentRoomChoices, agentMoving, showAgents, agentForm, agentError, hostsAgents,
      modelChoices, modelsForHome, MODES, stateLabel,
      nodeSkewed, anySkew, ourSchema, anyPlaintextLink,
      toggleAgents, newAgent, editAgent, cancelAgentForm, saveAgent,
      setAgentEnabled, removeAgent, loadAgents,
      templates, templateModelMissing, applyTemplate, useTemplate, saveTemplate, removeTemplate,
      prompts, placeholders, promptForm, promptError, promptName,
      newPrompt, editPrompt, cancelPromptForm, savePrompt, removePrompt,
    };
  },
}).mount('#app');
