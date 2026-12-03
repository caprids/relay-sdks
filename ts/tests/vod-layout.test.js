import { buildMsfCatalog, parseMsfCatalog } from '@caprid/moq-media';
import { describe, expect, it } from 'vitest';
import { catalogForNamespace } from '../examples/vod/layout.js';

const avcC = new Uint8Array([1, 0x64, 0, 0x1f, 0xff, 0xe1, 0, 4, 0x67, 0x64, 0, 0x1f, 1, 0, 2, 0x68, 0xee]);
const recorded = buildMsfCatalog({
  namespace: ['live', 'tv'],
  video: { codec: 'avc1.64001f', width: 1280, height: 720, initData: avcC },
  audio: {},
  mediaTimeline: {},
});
const decode = (bytes) => JSON.parse(new TextDecoder().decode(bytes));

describe('vod example: the catalog served from a recording', () => {
  it('names the serving namespace on every track, and changes nothing else', () => {
    const served = catalogForNamespace(recorded, ['vod', 'tv']);
    const before = decode(recorded);
    const after = decode(served);
    expect(before.tracks.map((track) => track.namespace)).toEqual(['live/tv', 'live/tv', 'live/tv']);
    expect(after.tracks.map((track) => track.namespace)).toEqual(['vod/tv', 'vod/tv', 'vod/tv']);
    expect(after).toEqual({ ...before, tracks: before.tracks.map((track) => ({ ...track, namespace: 'vod/tv' })) });
    // A player reading the served catalog subscribes beneath the serving namespace.
    const parsed = parseMsfCatalog(served, { catalogNamespace: ['elsewhere'] });
    expect(parsed.tracks.map((track) => track.namespace)).toEqual([
      ['vod', 'tv'],
      ['vod', 'tv'],
      ['vod', 'tv'],
    ]);
  });

  it('leaves a track entry without a namespace alone', () => {
    const mixed = new TextEncoder().encode(
      JSON.stringify({ version: '1', tracks: [{ name: 'video', namespace: 'live/tv' }, { name: 'audio' }] }),
    );
    expect(decode(catalogForNamespace(mixed, ['vod', 'tv']))).toEqual({
      version: '1',
      tracks: [{ name: 'video', namespace: 'vod/tv' }, { name: 'audio' }],
    });
  });

  it('returns the same bytes when there is nothing to rewrite', () => {
    expect(catalogForNamespace(recorded, ['live', 'tv'])).toBe(recorded);
    const noNamespace = new TextEncoder().encode(JSON.stringify({ version: '1', tracks: [{ name: 'video' }] }));
    expect(catalogForNamespace(noNamespace, ['vod', 'tv'])).toBe(noNamespace);
    for (const payload of [
      new Uint8Array([0xff, 0xfe]),
      new TextEncoder().encode('not json'),
      new TextEncoder().encode('[1]'),
    ])
      expect(catalogForNamespace(payload, ['vod', 'tv'])).toBe(payload);
  });
});
