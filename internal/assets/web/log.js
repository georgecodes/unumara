// The message log: ordering, de-duplication and mention rendering.
//
// Three facts from the API shape everything here. A message's identity is
// (node, seq), so the same message can arrive twice and must be stored once.
// Its order is the stamp, not its arrival time, so a message replicated from a
// node that was briefly unreachable can belong earlier than one already shown.
// And mentions are resolved by the server, so the client renders them rather
// than re-deciding who a message addresses.

// Mirrors the server's mention syntax, including the optional node qualifier.
const MENTION_RE = /(^|[^A-Za-z0-9_.@-])@([A-Za-z0-9_.-]{1,32}(?:@[A-Za-z0-9_.-]{1,32})?)/g;

export const keyOf = (m) => `${m.node}:${m.seq}`;

// compareStamps orders two stamps the way every node does.
export function compareStamps(a, b) {
  if (a.wall !== b.wall) return a.wall < b.wall ? -1 : 1;
  if (a.logical !== b.logical) return a.logical < b.logical ? -1 : 1;
  if (a.node === b.node) return 0;
  return a.node < b.node ? -1 : 1;
}

// MessageLog keeps messages unique by identity and sorted by stamp.
export class MessageLog {
  constructor() {
    this.items = [];
    this.seen = new Set();
  }

  clear() {
    this.items.length = 0;
    this.seen.clear();
  }

  get cursor() {
    const last = this.items[this.items.length - 1];
    return last ? stampToCursor(last.stamp) : '';
  }

  // add inserts a message in stamp order, ignoring one already held. It
  // returns true if the log changed. Insertion is a binary search from the end
  // because the overwhelmingly common case is a message that belongs last.
  add(message) {
    const key = keyOf(message);
    if (this.seen.has(key)) return false;
    this.seen.add(key);

    let lo = 0;
    let hi = this.items.length;
    while (lo < hi) {
      const mid = (lo + hi) >> 1;
      if (compareStamps(this.items[mid].stamp, message.stamp) <= 0) lo = mid + 1;
      else hi = mid;
    }
    this.items.splice(lo, 0, message);
    return true;
  }

  addAll(messages) {
    let changed = false;
    for (const m of messages || []) changed = this.add(m) || changed;
    return changed;
  }
}

export const stampToCursor = (s) => (s ? `${s.wall}.${s.logical}.${s.node}` : '');

// segments splits a message into plain text and mention spans for rendering.
//
// The server's resolved mentions decide both spelling and what counts: a token
// it did not record as a mention — a trailing full stop it treated as
// punctuation, or an email address — stays plain text. For an action notice the
// leading actor name becomes its own span so it can be clicked.
export function segments(message, isMe) {
  const out = [];
  const known = new Map((message.mentions || []).map((n) => [n.toLowerCase(), n]));
  const text = message.text || '';
  let pos = 0;

  if (message.kind !== 'chat' && message.author && text.startsWith(message.author)) {
    out.push({ text: message.author, actor: true, name: message.author });
    pos = message.author.length;
  }

  MENTION_RE.lastIndex = pos;
  let match;
  while ((match = MENTION_RE.exec(text)) !== null) {
    let token = match[2];
    let name = known.get(token.toLowerCase());
    // The server peels trailing punctuation off a name; follow it, so
    // "@bob." highlights "@bob" and leaves the stop as text.
    while (!name && /[.-]$/.test(token)) {
      token = token.slice(0, -1);
      name = known.get(token.toLowerCase());
    }
    if (!name) continue;

    const start = match.index + match[1].length;
    if (start > pos) out.push({ text: text.slice(pos, start) });
    out.push({ text: `@${token}`, mention: true, name, me: isMe(name) });
    pos = start + 1 + token.length;
  }
  if (pos < text.length) out.push({ text: text.slice(pos) });
  return out;
}

// formatTime renders a timestamp for display: clock time today, with the date
// once the conversation is older than that.
export function formatTime(iso) {
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return '';
  const sameDay = d.toDateString() === new Date().toDateString();
  return sameDay
    ? d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })
    : d.toLocaleString([], { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit' });
}
