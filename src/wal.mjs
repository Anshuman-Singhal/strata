// Write-ahead log. Every mutation is appended here and fsynced (when sync
// is on) before it touches the memtable, so a crash can only lose data that
// was never acknowledged. On open, the log is replayed and any torn tail
// (a record whose CRC fails, or a partial write) is truncated, which is the
// standard crash-recovery contract for an LSM engine.

import fs from 'node:fs';
import { decodeWalRecord, encodeWalRecord } from './codec.mjs';

export class Wal {
  constructor(path) {
    this.path = path;
    this.fd = fs.openSync(path, 'a+');
    this.offset = fs.fstatSync(this.fd).size;
  }

  append(entry, sync = true) {
    const record = encodeWalRecord(entry);
    fs.writeSync(this.fd, record, 0, record.length, this.offset);
    this.offset += record.length;
    if (sync) fs.fsyncSync(this.fd);
  }

  // Replays the log into `apply(entry)`. Returns { entries, maxSeq, torn }.
  // A torn tail is truncated in place so the next append is clean.
  replay(apply) {
    const size = fs.fstatSync(this.fd).size;
    const buf = Buffer.alloc(size);
    fs.readSync(this.fd, buf, 0, size, 0);
    let offset = 0;
    let entries = 0;
    let maxSeq = 0;
    let torn = false;
    while (offset < size) {
      const decoded = decodeWalRecord(buf, offset);
      if (!decoded) {
        torn = true;
        break;
      }
      apply(decoded.entry);
      entries++;
      if (decoded.entry.seq > maxSeq) maxSeq = decoded.entry.seq;
      offset = decoded.nextOffset;
    }
    if (torn) {
      fs.ftruncateSync(this.fd, offset);
      this.offset = offset;
    } else {
      this.offset = size;
    }
    return { entries, maxSeq, torn };
  }

  close() {
    fs.closeSync(this.fd);
  }
}
