// A skiplist keyed by string, where each key holds a list of versions
// (newest first). The memtable keeps every version, not just the latest,
// so a snapshot taken at sequence N can still read the value that was
// current at N after later overwrites.

const MAX_LEVEL = 12;
const P = 0.5;

function randomLevel() {
  let level = 1;
  while (Math.random() < P && level < MAX_LEVEL) level++;
  return level;
}

class Node {
  constructor(key, level) {
    this.key = key;
    this.versions = [];
    this.forward = new Array(level).fill(null);
  }
}

export class Skiplist {
  constructor() {
    this.head = new Node('', MAX_LEVEL);
    this.level = 1;
    this.size = 0;
    this.bytes = 0;
  }

  // Insert a version. Versions for a key stay sorted newest first.
  put(entry) {
    const update = new Array(MAX_LEVEL).fill(this.head);
    let node = this.head;
    for (let i = this.level - 1; i >= 0; i--) {
      while (node.forward[i] && node.forward[i].key < entry.key) node = node.forward[i];
      update[i] = node;
    }
    const next = node.forward[0];
    if (next && next.key === entry.key) {
      next.versions.unshift({ seq: entry.seq, type: entry.type, value: entry.value });
      this.bytes += entry.key.length + (entry.value ? entry.value.length : 0);
      this.size++;
      return;
    }
    const level = randomLevel();
    if (level > this.level) {
      for (let i = this.level; i < level; i++) update[i] = this.head;
      this.level = level;
    }
    const fresh = new Node(entry.key, level);
    fresh.versions.push({ seq: entry.seq, type: entry.type, value: entry.value });
    for (let i = 0; i < level; i++) {
      fresh.forward[i] = update[i].forward[i];
      update[i].forward[i] = fresh;
    }
    this.bytes += entry.key.length + (entry.value ? entry.value.length : 0);
    this.size++;
  }

  // Newest version of key visible at maxSeq (Infinity = latest).
  get(key, maxSeq = Infinity) {
    let node = this.head;
    for (let i = this.level - 1; i >= 0; i--) {
      while (node.forward[i] && node.forward[i].key < key) node = node.forward[i];
    }
    const found = node.forward[0];
    if (!found || found.key !== key) return null;
    for (const v of found.versions) {
      if (v.seq <= maxSeq) return v;
    }
    return null;
  }

  // All versions of every key, in (key asc, seq desc) order.
  *entries() {
    let node = this.head.forward[0];
    while (node) {
      for (const v of node.versions) {
        yield { key: node.key, seq: v.seq, type: v.type, value: v.value };
      }
      node = node.forward[0];
    }
  }

  // Iterator over one key's versions, newest first.
  *versionsOf(key) {
    const node = this.#find(key);
    if (!node) return;
    for (const v of node.versions) yield { key, seq: v.seq, type: v.type, value: v.value };
  }

  #find(key) {
    let node = this.head;
    for (let i = this.level - 1; i >= 0; i--) {
      while (node.forward[i] && node.forward[i].key < key) node = node.forward[i];
    }
    const found = node.forward[0];
    return found && found.key === key ? found : null;
  }
}
