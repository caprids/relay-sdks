#!/usr/bin/env node
/**
 * Add a Dolby Vision configuration box (`dvvC`, profile 8.4: an HLG-compatible base layer, as an iPhone writes) to the
 * `hvc1` sample entry of an MP4 whose `moov` follows its `mdat`, so no chunk offset moves. Only the box is added: the
 * samples carry no Dolby Vision RPU NAL units. Used to make `main10-hlg-dv84.mp4` (see ../README.md):
 *
 *   node add-dvvc.mjs main10-hlg-hvc1.mp4 main10-hlg-dv84.mp4
 */
import { readFileSync, writeFileSync } from 'node:fs';

const [input, output] = process.argv.slice(2);
if (!input || !output) throw new Error('usage: add-dvvc.mjs <in.mp4> <out.mp4>');
const file = readFileSync(input);

// dvvC payload (Dolby Vision streams within the ISO base media file format, v2.x): version 1.0, profile 8, level 1,
// RPU present, no enhancement layer, base layer present, base layer signal compatibility 4 (HLG), the rest reserved.
const payload = Buffer.alloc(24);
payload[0] = 1;
payload[1] = 0;
payload.writeUInt16BE((8 << 9) | (1 << 3) | (1 << 2) | (0 << 1) | 1, 2);
payload[4] = 4 << 4;
const dvvc = Buffer.concat([Buffer.from([0, 0, 0, 32]), Buffer.from('dvvC'), payload]);

/** The boxes in `[start, end)`: `{ start, size, type }`. */
function boxes(start, end) {
  const found = [];
  for (let at = start; at + 8 <= end; ) {
    const size = file.readUInt32BE(at);
    if (size < 8) throw new Error(`unsupported box size ${size} at ${at}`);
    found.push({ start: at, size, type: file.toString('latin1', at + 4, at + 8) });
    at += size;
  }
  return found;
}

const top = boxes(0, file.length);
const moov = top.find((box) => box.type === 'moov');
const mdat = top.find((box) => box.type === 'mdat');
if (!moov || !mdat || moov.start < mdat.start) throw new Error('the moov must follow the mdat');

// moov > trak > mdia > minf > stbl > stsd > hvc1: the hvc1 entry's children start 78 bytes in (visual sample entry),
// and stsd's entries 8 bytes after its header (version, flags, entry count).
const child = (parent, type, skip = 0) => {
  const box = boxes(parent.start + 8 + skip, parent.start + parent.size).find((entry) => entry.type === type);
  if (!box) throw new Error(`no ${type} in ${parent.type}`);
  return box;
};
const trak = boxes(moov.start + 8, moov.start + moov.size)
  .filter((box) => box.type === 'trak')
  .find((box) => {
    try {
      child(child(child(child(child(box, 'mdia'), 'minf'), 'stbl'), 'stsd', 0), 'hvc1', 8);
      return true;
    } catch {
      return false;
    }
  });
if (!trak) throw new Error('no hvc1 track');
const mdia = child(trak, 'mdia');
const minf = child(mdia, 'minf');
const stbl = child(minf, 'stbl');
const stsd = child(stbl, 'stsd');
const hvc1 = child(stsd, 'hvc1', 8);
const hvcc = child(hvc1, 'hvcC', 78);

const insertAt = hvcc.start + hvcc.size;
const out = Buffer.concat([file.subarray(0, insertAt), dvvc, file.subarray(insertAt)]);
for (const box of [moov, trak, mdia, minf, stbl, stsd, hvc1]) out.writeUInt32BE(box.size + dvvc.length, box.start);
writeFileSync(output, out);
