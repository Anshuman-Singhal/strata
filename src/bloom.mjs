// Bloom filter: a small bit array that answers "definitely not in this
// SSTable" for most misses, so a point lookup usually reads zero blocks.
// False positives are allowed (they cost one extra block read); false
// negatives are not, and the tests prove it.

function fnv1a(str, seed) {
  let h = seed >>> 0;
  for (let i = 0; i < str.length; i++) {
    h ^= str.charCodeAt(i);
    h = Math.imul(h, 0x01000193) >>> 0;
  }
  return h >>> 0;
}

export class BloomFilter {
  // bitsPerKey ~10 gives about a 1% false positive rate at k = 7.
  constructor(expectedKeys, bitsPerKey = 10) {
    this.numBits = Math.max(64, Math.ceil(expectedKeys * bitsPerKey));
    this.numHashes = 7;
    this.bytes = Buffer.alloc(Math.ceil(this.numBits / 8));
  }

  static fromBuffer(buf, numBits, numHashes) {
    // Build a real instance (not Object.create) so the private #positions
    // method keeps its class brand, then swap in the stored bit array.
    const f = new BloomFilter(1);
    f.numBits = numBits;
    f.numHashes = numHashes;
    f.bytes = Buffer.from(buf);
    return f;
  }

  #positions(key) {
    const h1 = fnv1a(key, 0x811c9dc5);
    const h2 = (fnv1a(key, 0x01000193) | 1) >>> 0;
    const out = [];
    for (let i = 0; i < this.numHashes; i++) {
      out.push((h1 + i * h2) % this.numBits);
    }
    return out;
  }

  add(key) {
    for (const pos of this.#positions(key)) {
      this.bytes[pos >> 3] |= 1 << (pos & 7);
    }
  }

  mightContain(key) {
    for (const pos of this.#positions(key)) {
      if (!(this.bytes[pos >> 3] & (1 << (pos & 7)))) return false;
    }
    return true;
  }

  serialize() {
    const header = Buffer.alloc(8);
    header.writeUInt32LE(this.numBits, 0);
    header.writeUInt32LE(this.numHashes, 4);
    return Buffer.concat([header, this.bytes]);
  }

  static deserialize(buf) {
    const numBits = buf.readUInt32LE(0);
    const numHashes = buf.readUInt32LE(4);
    return BloomFilter.fromBuffer(buf.subarray(8), numBits, numHashes);
  }
}
