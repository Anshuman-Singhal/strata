// Binary record codec shared by the WAL and the SSTable blocks.
//
// One entry on disk, little-endian:
//   seq:u64  type:u8 (1 = put, 0 = delete)  keyLen:u32  valLen:u32  key  value
// WAL records add a leading crc32:u32 over everything after it, so a torn
// tail (partial write, or garbage) is detectable on replay.
//
// Entries are ordered by (key ascending, seq descending): the newest version
// of a key always sorts first, which is what makes point lookups and the
// compaction merge cheap.

import { crc32 } from './crc.mjs';

export const PUT = 1;
export const DEL = 0;

export function compareEntries(a, b) {
  if (a.key < b.key) return -1;
  if (a.key > b.key) return 1;
  return b.seq - a.seq;
}

export function encodeEntry(entry) {
  const key = Buffer.from(entry.key, 'utf8');
  const val = entry.type === PUT ? Buffer.from(entry.value, 'utf8') : Buffer.alloc(0);
  const buf = Buffer.alloc(8 + 1 + 4 + 4 + key.length + val.length);
  buf.writeBigUInt64LE(BigInt(entry.seq), 0);
  buf[8] = entry.type;
  buf.writeUInt32LE(key.length, 9);
  buf.writeUInt32LE(val.length, 13);
  key.copy(buf, 17);
  val.copy(buf, 17 + key.length);
  return buf;
}

export function decodeEntry(buf, offset = 0) {
  if (buf.length - offset < 17) return null;
  const seq = Number(buf.readBigUInt64LE(offset));
  const type = buf[offset + 8];
  const keyLen = buf.readUInt32LE(offset + 9);
  const valLen = buf.readUInt32LE(offset + 13);
  const end = offset + 17 + keyLen + valLen;
  if (end > buf.length) return null;
  if (type !== PUT && type !== DEL) return null;
  return {
    entry: {
      seq,
      type,
      key: buf.toString('utf8', offset + 17, offset + 17 + keyLen),
      value: type === PUT ? buf.toString('utf8', offset + 17 + keyLen, end) : null,
    },
    nextOffset: end,
  };
}

// WAL framing: [crc32:u32][entry...]. Returns the full framed record.
export function encodeWalRecord(entry) {
  const body = encodeEntry(entry);
  const out = Buffer.alloc(4 + body.length);
  out.writeUInt32LE(crc32(body), 0);
  body.copy(out, 4);
  return out;
}

// Reads one WAL record at offset. Returns null on a torn or corrupt tail,
// which is a normal crash artifact, not an error.
export function decodeWalRecord(buf, offset = 0) {
  if (buf.length - offset < 4 + 17) return null;
  const want = buf.readUInt32LE(offset);
  const decoded = decodeEntry(buf, offset + 4);
  if (!decoded) return null;
  const body = buf.subarray(offset + 4, decoded.nextOffset);
  if (crc32(body) !== want) return null;
  return { entry: decoded.entry, nextOffset: decoded.nextOffset };
}
