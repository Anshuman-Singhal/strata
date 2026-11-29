// SSTable: the immutable on-disk format. Layout, in order:
//   data blocks (entries packed to ~4 KiB each)
//   index block: [count:u32] then per block [keyLen:u32][firstKey][offset:u64][len:u32]
//   bloom filter: [numBits:u32][numHashes:u32][bits...]
//   footer (32 bytes): [indexOffset:u64][indexLen:u32][bloomOffset:u64][bloomLen:u32][magic:u32][version:u32]
//
// Entries inside a table are sorted by (key asc, seq desc), so the first
// entry for a key is always its newest version. A point lookup checks the
// bloom filter, binary-searches the sparse index, and scans one block.

import fs from 'node:fs';
import { BloomFilter } from './bloom.mjs';
import { decodeEntry, encodeEntry } from './codec.mjs';

export const BLOCK_SIZE = 4096;
const MAGIC = 0x53545254; // "STRT"
const FOOTER_SIZE = 32;

export class SSTableWriter {
  // entries: iterable of { key, seq, type, value } already sorted by
  // (key asc, seq desc). Returns table metadata for the manifest.
  static write(path, entries) {
    entries = [...entries];
    const fd = fs.openSync(path, 'w');
    const index = [];
    const bloom = new BloomFilter(Math.max(1, entries.length));
    let block = Buffer.alloc(0);
    let blockFirstKey = null;
    let offset = 0;
    let count = 0;
    let minKey = null;
    let maxKey = null;
    let bytes = 0;

    const flushBlock = () => {
      if (block.length === 0) return;
      fs.writeSync(fd, block, 0, block.length, offset);
      index.push({ firstKey: blockFirstKey, offset, length: block.length });
      offset += block.length;
      block = Buffer.alloc(0);
      blockFirstKey = null;
    };

    for (const entry of entries) {
      const encoded = encodeEntry(entry);
      bloom.add(entry.key);
      if (block.length > 0 && block.length + encoded.length > BLOCK_SIZE) flushBlock();
      if (blockFirstKey === null) blockFirstKey = entry.key;
      block = Buffer.concat([block, encoded]);
      count++;
      if (minKey === null || entry.key < minKey) minKey = entry.key;
      if (maxKey === null || entry.key > maxKey) maxKey = entry.key;
    }
    flushBlock();

    // Index block.
    const indexParts = [Buffer.alloc(4)];
    indexParts[0].writeUInt32LE(index.length, 0);
    for (const item of index) {
      const keyBuf = Buffer.from(item.firstKey, 'utf8');
      const header = Buffer.alloc(4 + 8 + 4);
      header.writeUInt32LE(keyBuf.length, 0);
      header.writeBigUInt64LE(BigInt(item.offset), 4);
      header.writeUInt32LE(item.length, 12);
      indexParts.push(header, keyBuf);
    }
    const indexBuf = Buffer.concat(indexParts);
    const indexOffset = offset;
    fs.writeSync(fd, indexBuf, 0, indexBuf.length, offset);
    offset += indexBuf.length;

    // Bloom filter.
    const bloomBuf = bloom.serialize();
    const bloomOffset = offset;
    fs.writeSync(fd, bloomBuf, 0, bloomBuf.length, offset);
    offset += bloomBuf.length;

    // Footer.
    const footer = Buffer.alloc(FOOTER_SIZE);
    footer.writeBigUInt64LE(BigInt(indexOffset), 0);
    footer.writeUInt32LE(indexBuf.length, 8);
    footer.writeBigUInt64LE(BigInt(bloomOffset), 12);
    footer.writeUInt32LE(bloomBuf.length, 20);
    footer.writeUInt32LE(MAGIC, 24);
    footer.writeUInt32LE(1, 28);
    fs.writeSync(fd, footer, 0, footer.length, offset);
    offset += footer.length;

    fs.fsyncSync(fd);
    fs.closeSync(fd);
    bytes = offset;
    return { file: path.split('/').pop(), minKey, maxKey, count, bytes };
  }
}

export class SSTableReader {
  constructor(path) {
    this.path = path;
    this.fd = fs.openSync(path, 'r');
    const size = fs.fstatSync(this.fd).size;
    if (size < FOOTER_SIZE) throw new Error(`SSTable ${path} is too small to hold a footer`);
    const footer = Buffer.alloc(FOOTER_SIZE);
    fs.readSync(this.fd, footer, 0, FOOTER_SIZE, size - FOOTER_SIZE);
    if (footer.readUInt32LE(24) !== MAGIC) throw new Error(`SSTable ${path} has a bad magic number`);
    const indexOffset = Number(footer.readBigUInt64LE(0));
    const indexLen = footer.readUInt32LE(8);
    const bloomOffset = Number(footer.readBigUInt64LE(12));
    const bloomLen = footer.readUInt32LE(20);
    const indexBuf = Buffer.alloc(indexLen);
    fs.readSync(this.fd, indexBuf, 0, indexLen, indexOffset);
    const bloomBuf = Buffer.alloc(bloomLen);
    fs.readSync(this.fd, bloomBuf, 0, bloomLen, bloomOffset);
    this.bloom = BloomFilter.deserialize(bloomBuf);
    this.index = [];
    const count = indexBuf.readUInt32LE(0);
    let pos = 4;
    for (let i = 0; i < count; i++) {
      const keyLen = indexBuf.readUInt32LE(pos);
      const offset = Number(indexBuf.readBigUInt64LE(pos + 4));
      const length = indexBuf.readUInt32LE(pos + 12);
      const firstKey = indexBuf.toString('utf8', pos + 16, pos + 16 + keyLen);
      this.index.push({ firstKey, offset, length });
      pos += 16 + keyLen;
    }
    this.blocksRead = 0;
    this.bloomRejects = 0;
  }

  #readBlock(item) {
    const buf = Buffer.alloc(item.length);
    fs.readSync(this.fd, buf, 0, item.length, item.offset);
    this.blocksRead++;
    const entries = [];
    let pos = 0;
    while (pos < buf.length) {
      const decoded = decodeEntry(buf, pos);
      if (!decoded) break;
      entries.push(decoded.entry);
      pos = decoded.nextOffset;
    }
    return entries;
  }

  // Newest version of key visible at maxSeq, or null.
  get(key, maxSeq = Infinity) {
    if (!this.bloom.mightContain(key)) {
      this.bloomRejects++;
      return null;
    }
    let lo = 0;
    let hi = this.index.length - 1;
    let blockIdx = -1;
    while (lo <= hi) {
      const mid = (lo + hi) >> 1;
      if (this.index[mid].firstKey <= key) {
        blockIdx = mid;
        lo = mid + 1;
      } else {
        hi = mid - 1;
      }
    }
    if (blockIdx < 0) return null;
    for (const entry of this.#readBlock(this.index[blockIdx])) {
      if (entry.key === key && entry.seq <= maxSeq) return entry;
      if (entry.key > key) break;
    }
    return null;
  }

  // Every entry in (key asc, seq desc) order, filtered to seq <= maxSeq.
  *entries(maxSeq = Infinity) {
    for (const item of this.index) {
      for (const entry of this.#readBlock(item)) {
        if (entry.seq <= maxSeq) yield entry;
      }
    }
  }

  close() {
    fs.closeSync(this.fd);
  }
}
