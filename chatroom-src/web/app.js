const { createApp, ref, nextTick, onBeforeUnmount } = Vue;

const POLL_INTERVAL_MS = 2000;
const PAGE_SIZE = 200;
// Mirrors the server's mention syntax: @ followed by a username, not glued to a word.
const MENTION_RE = /(^|[^A-Za-z0-9_.-])@([A-Za-z0-9_.-]{1,32})/g;
const BASE_TITLE = document.title;

createApp({
  setup() {
    const username = ref(localStorage.getItem('chat.username') || '');
    const token = ref('');
    const joined = ref(false);
    const busy = ref(false);
    const error = ref('');
    const draft = ref('');
    const messages = ref([]);
    const users = ref([]);
    const logEl = ref(null);
    const draftEl = ref(null);

    const suggestions = ref([]);
    const suggestIndex = ref(0);
    const room = ref({ ended: false });
    const confirmingEnd = ref(false);
    const endReason = ref('');

    let lastId = 0;
    let timer = null;
    let unreadMentions = 0;

    function isMe(name) {
      return !!name && name.toLowerCase() === username.value.toLowerCase();
    }

    function mentionsMe(m) {
      return (m.mentions || []).some(isMe);
    }

    // Splits message text into plain and @mention segments for rendering.
    // Server-resolved mentions win on spelling; trailing '.'/'-' that the
    // server treated as punctuation are left as plain text. For an action
    // notice the leading actor name becomes its own segment.
    function segments(m) {
      const out = [];
      const known = new Map((m.mentions || []).map((n) => [n.toLowerCase(), n]));
      const text = m.text;
      let pos = 0;
      if (m.kind !== 'chat' && m.actor && text.startsWith(m.actor)) {
        out.push({ text: m.actor, actor: true, name: m.actor });
        pos = m.actor.length;
      }
      MENTION_RE.lastIndex = pos;
      let match;
      while ((match = MENTION_RE.exec(text)) !== null) {
        let token = match[2];
        let name = known.get(token.toLowerCase());
        while (!name && /[.-]$/.test(token)) {
          token = token.slice(0, -1);
          name = known.get(token.toLowerCase());
        }
        if (!name) continue;
        const start = match.index + match[1].length;
        if (start > pos) out.push({ text: text.slice(pos, start) });
        out.push({ text: '@' + token, mention: true, name });
        pos = start + 1 + token.length;
      }
      if (pos < text.length) out.push({ text: text.slice(pos) });
      return out;
    }

    function updateTitle() {
      document.title = unreadMentions > 0 ? `(${unreadMentions}) ${BASE_TITLE}` : BASE_TITLE;
    }
    document.addEventListener('visibilitychange', () => {
      if (!document.hidden) {
        unreadMentions = 0;
        updateTitle();
      }
    });

    // --- @ autocomplete -------------------------------------------------

    function mentionPrefix() {
      const el = draftEl.value;
      if (!el) return null;
      const upto = draft.value.slice(0, el.selectionStart);
      const m = /(^|[^A-Za-z0-9_.-])@([A-Za-z0-9_.-]*)$/.exec(upto);
      if (!m) return null;
      return { start: upto.length - m[2].length - 1, partial: m[2] };
    }

    function updateSuggestions() {
      const ctx = mentionPrefix();
      if (!ctx) {
        suggestions.value = [];
        return;
      }
      const partial = ctx.partial.toLowerCase();
      suggestions.value = users.value
        .filter((u) => !isMe(u) && u.toLowerCase().startsWith(partial))
        .slice(0, 8);
      suggestIndex.value = 0;
    }

    function pickSuggestion(name) {
      const ctx = mentionPrefix();
      const el = draftEl.value;
      if (!ctx || !el) return;
      const before = draft.value.slice(0, ctx.start);
      const after = draft.value.slice(el.selectionStart);
      const insert = '@' + name + (after.startsWith(' ') ? '' : ' ');
      draft.value = before + insert + after;
      suggestions.value = [];
      nextTick(() => {
        const caret = before.length + insert.length;
        el.focus();
        el.setSelectionRange(caret, caret);
      });
    }

    function onDraftKey(e) {
      if (!suggestions.value.length) return;
      switch (e.key) {
        case 'ArrowDown':
          suggestIndex.value = (suggestIndex.value + 1) % suggestions.value.length;
          break;
        case 'ArrowUp':
          suggestIndex.value = (suggestIndex.value - 1 + suggestions.value.length) % suggestions.value.length;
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

    // Inserts "@name " at the caret, used by the sidebar and author names.
    function insertMention(name) {
      if (isMe(name) || !joined.value) return;
      const el = draftEl.value;
      const caret = el ? el.selectionStart : draft.value.length;
      const before = draft.value.slice(0, caret);
      const after = draft.value.slice(caret);
      const pad = before && !/\s$/.test(before) ? ' ' : '';
      const insert = pad + '@' + name + ' ';
      draft.value = before + insert + after;
      suggestions.value = [];
      nextTick(() => {
        if (!el) return;
        el.focus();
        el.setSelectionRange(before.length + insert.length, before.length + insert.length);
      });
    }

    async function api(path, body) {
      const res = await fetch(path, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
      });
      if (res.status === 204) return {};
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        const err = new Error(data.error || res.statusText);
        err.status = res.status;
        throw err;
      }
      return data;
    }

    function scrollToBottom() {
      nextTick(() => {
        if (logEl.value) logEl.value.scrollTop = logEl.value.scrollHeight;
      });
    }

    function absorb(data) {
      let added = false;
      for (const m of data.messages || []) {
        if (m.id > lastId) {
          messages.value.push(m);
          lastId = m.id;
          added = true;
          if (document.hidden && !isMe(m.kind === 'chat' ? m.username : m.actor) && mentionsMe(m)) unreadMentions++;
        }
      }
      if (data.users) {
        users.value = data.users;
        if (suggestions.value.length) updateSuggestions();
      }
      if (data.room) {
        room.value = data.room;
        if (data.room.ended) {
          confirmingEnd.value = false;
          suggestions.value = [];
        }
      }
      if (added) {
        scrollToBottom();
        updateTitle();
      }
      return (data.messages || []).length >= PAGE_SIZE;
    }

    async function poll(text = '') {
      if (!joined.value) return;
      try {
        const data = await api('/api/chat', {
          username: username.value,
          token: token.value,
          text,
          since: lastId,
        });
        error.value = '';
        // If a full page came back there may be more history to catch up on.
        if (absorb(data)) return poll();
      } catch (e) {
        if (e.status === 401) {
          resetSession();
          error.value = 'Your session expired. Please join again.';
        } else {
          error.value = e.message;
        }
      }
    }

    async function join() {
      if (!username.value || busy.value) return;
      busy.value = true;
      error.value = '';
      try {
        const data = await api('/api/chat/hello', { username: username.value });
        username.value = data.username;
        token.value = data.token;
        localStorage.setItem('chat.username', data.username);
        messages.value = [];
        lastId = 0;
        room.value = data.room || { ended: false };
        confirmingEnd.value = false;
        endReason.value = '';
        joined.value = true;
        await poll();
        timer = setInterval(poll, POLL_INTERVAL_MS);
        nextTick(() => draftEl.value && draftEl.value.focus());
      } catch (e) {
        error.value = e.message;
      } finally {
        busy.value = false;
      }
    }

    // Ends the chat for everyone, after the inline confirmation.
    async function endChat() {
      if (busy.value || room.value.ended) return;
      busy.value = true;
      try {
        const data = await api('/api/chat/end', {
          username: username.value,
          token: token.value,
          reason: endReason.value,
          since: lastId,
        });
        error.value = '';
        confirmingEnd.value = false;
        endReason.value = '';
        absorb(data);
      } catch (e) {
        if (e.status === 401) {
          resetSession();
          error.value = 'Your session expired. Please join again.';
        } else {
          error.value = e.message;
          if (e.status === 409) confirmingEnd.value = false;
        }
      } finally {
        busy.value = false;
      }
    }

    // "/me <text>" performs an action instead of sending a chat message. The
    // first @mention in the text, if any, becomes the action's recipient.
    async function performAction(text) {
      MENTION_RE.lastIndex = 0;
      const first = MENTION_RE.exec(text);
      const recipient = first ? first[2].replace(/[.-]+$/, '') : '';
      try {
        const data = await api('/api/action', {
          username: username.value,
          token: token.value,
          text,
          recipient,
          since: lastId,
        });
        error.value = '';
        if (absorb(data)) return poll();
      } catch (e) {
        if (e.status === 401) {
          resetSession();
          error.value = 'Your session expired. Please join again.';
        } else {
          error.value = e.message;
        }
      }
    }

    async function send() {
      const text = draft.value.trim();
      if (!text || busy.value || room.value.ended) return;
      draft.value = '';
      suggestions.value = [];
      busy.value = true;
      try {
        const me = /^\/me\s+(.+)$/s.exec(text);
        if (me) {
          await performAction(me[1].trim());
        } else {
          await poll(text);
        }
      } finally {
        busy.value = false;
        nextTick(() => draftEl.value && draftEl.value.focus());
      }
    }

    function resetSession() {
      if (timer) clearInterval(timer);
      timer = null;
      joined.value = false;
      token.value = '';
      users.value = [];
    }

    async function leave() {
      const sess = { username: username.value, token: token.value };
      resetSession();
      error.value = '';
      try {
        await api('/api/chat/bye', sess);
      } catch (_) {
        // Already gone or expired; nothing to do.
      }
    }

    function formatTime(iso) {
      const d = new Date(iso);
      const now = new Date();
      const sameDay = d.toDateString() === now.toDateString();
      return sameDay
        ? d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })
        : d.toLocaleString([], { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit' });
    }

    onBeforeUnmount(() => timer && clearInterval(timer));
    window.addEventListener('beforeunload', () => {
      if (joined.value && navigator.sendBeacon) {
        navigator.sendBeacon('/api/chat/bye', new Blob(
          [JSON.stringify({ username: username.value, token: token.value })],
          { type: 'application/json' }));
      }
    });

    return {
      username, joined, busy, error, draft, messages, users, logEl, draftEl,
      suggestions, suggestIndex, room, confirmingEnd, endReason,
      join, send, leave, endChat, formatTime, isMe, mentionsMe, segments,
      updateSuggestions, pickSuggestion, onDraftKey, insertMention,
    };
  },
}).mount('#app');
