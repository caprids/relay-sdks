/**
 * The on-disk layout of a recorded broadcast, which `vod.mjs record` writes and `vod.mjs serve` and `fetch` read.
 *
 *   <dir>/manifest.json       the broadcast: its tracks, each with its track properties and Largest Object
 *   <dir>/<track>/<group>.grp one file per recorded group, holding that group's objects
 *
 * A track's directory is its name, percent-encoded (`encodeURIComponent`). A group file is the group's objects in
 * Object ID order, each one record:
 *
 *   Object ID           uint32, big-endian
 *   Properties length   uint32, big-endian: the byte length of the JSON that follows (0 for none)
 *   Properties          UTF-8 JSON: an array of { type, value }, value a number or { base64 } for a byte value
 *   Payload length      uint32, big-endian
 *   Payload             the object's payload, exactly as it arrived
 *
 * The manifest:
 *
 *   {
 *     "format": "caprid-vod/1",
 *     "namespace": ["..."],              the namespace it was recorded from
 *     "recordedAt": "<ISO 8601>",
 *     "tracks": {
 *       "<track>": {
 *         "trackProperties": [{ "type": 8, "value": 1000000 }],   as the relay's SUBSCRIBE_OK carried them
 *         "groups": [12, 13, 14],                                  the recorded group IDs, ascending
 *         "largestObject": { "group": 14, "object": 29 }          the last recorded Location
 *       }
 *     }
 *   }
 *
 * Group IDs keep the values they had live; a group the recording missed has no file. The catalog track's group files
 * hold the catalog as it arrived, so it names the namespace it was recorded from; `serve` and `fetch` pass it through
 * {@link catalogForNamespace}.
 */
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

export const MANIFEST = 'manifest.json';
export const FORMAT = 'caprid-vod/1';

/** A track's directory under the recording. */
export function trackDirectory(dir, track) {
  return join(dir, encodeURIComponent(track));
}

/** A group's file under the recording. */
export function groupFile(dir, track, group) {
  return join(trackDirectory(dir, track), `${group}.grp`);
}

/** Properties as JSON values: numbers stay numbers, byte values become { base64 }. */
export function propertiesToJson(properties = []) {
  return properties.map(({ type, value }) =>
    typeof value === 'number' ? { type, value } : { type, value: { base64: Buffer.from(value).toString('base64') } },
  );
}

/** The inverse of {@link propertiesToJson}. */
export function propertiesFromJson(properties = []) {
  return properties.map(({ type, value }) =>
    typeof value === 'number' ? { type, value } : { type, value: new Uint8Array(Buffer.from(value.base64, 'base64')) },
  );
}

/** Encode a group's objects ({ objectId, properties, payload }) as a group file. */
export function encodeGroup(objects) {
  const parts = [];
  for (const { objectId, properties = [], payload } of objects) {
    const json = properties.length > 0 ? Buffer.from(JSON.stringify(propertiesToJson(properties))) : Buffer.alloc(0);
    const header = Buffer.alloc(8);
    header.writeUInt32BE(objectId, 0);
    header.writeUInt32BE(json.length, 4);
    const length = Buffer.alloc(4);
    length.writeUInt32BE(payload.byteLength, 0);
    parts.push(header, json, length, Buffer.from(payload.buffer, payload.byteOffset, payload.byteLength));
  }
  return Buffer.concat(parts);
}

/** Decode a group file into its objects ({ objectId, properties, payload }). */
export function decodeGroup(bytes) {
  const objects = [];
  let offset = 0;
  while (offset < bytes.length) {
    const objectId = bytes.readUInt32BE(offset);
    const jsonLength = bytes.readUInt32BE(offset + 4);
    offset += 8;
    const properties =
      jsonLength > 0
        ? propertiesFromJson(JSON.parse(bytes.subarray(offset, offset + jsonLength).toString('utf8')))
        : [];
    offset += jsonLength;
    const payloadLength = bytes.readUInt32BE(offset);
    offset += 4;
    const payload = new Uint8Array(bytes.subarray(offset, offset + payloadLength));
    offset += payloadLength;
    objects.push({ objectId, properties, payload });
  }
  return objects;
}

export async function writeGroup(dir, track, group, objects) {
  await mkdir(trackDirectory(dir, track), { recursive: true });
  await writeFile(groupFile(dir, track, group), encodeGroup(objects));
}

/** A recorded group's objects, or `undefined` when the recording has no file for it. */
export async function readGroup(dir, track, group) {
  try {
    return decodeGroup(await readFile(groupFile(dir, track, group)));
  } catch (error) {
    if (error?.code === 'ENOENT') return undefined;
    throw error;
  }
}

export async function writeManifest(dir, manifest) {
  await mkdir(dir, { recursive: true });
  await writeFile(join(dir, MANIFEST), `${JSON.stringify(manifest, null, 2)}\n`);
}

export async function readManifest(dir) {
  const manifest = JSON.parse(await readFile(join(dir, MANIFEST), 'utf8'));
  if (manifest.format !== FORMAT) throw new Error(`${join(dir, MANIFEST)} is not a ${FORMAT} manifest`);
  return manifest;
}

/**
 * A catalog payload whose track entries name `namespace` (an array of fields) instead of the one it was recorded from.
 *
 * The catalog dialect writes each track's `namespace` slash-joined (see `buildMsfCatalog`), and a recording keeps the
 * catalog as it arrived. `serve` publishes every recorded track under its own `--namespace`, so the catalog it serves
 * must name that namespace, or a player would subscribe to the live one. Every entry with a `namespace` gets the new
 * one; an entry without it inherits the catalog's own and is left alone. A payload that is not a JSON catalog with a
 * `tracks` array, or already names `namespace` everywhere, comes back unchanged, the same bytes.
 */
export function catalogForNamespace(payload, namespace) {
  let catalog;
  try {
    catalog = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(payload));
  } catch {
    return payload;
  }
  if (!Array.isArray(catalog?.tracks)) return payload;
  const joined = namespace.join('/');
  const named = (entry) => entry !== null && typeof entry === 'object' && typeof entry.namespace === 'string';
  if (!catalog.tracks.some((entry) => named(entry) && entry.namespace !== joined)) return payload;
  catalog.tracks = catalog.tracks.map((entry) => (named(entry) ? { ...entry, namespace: joined } : entry));
  return new TextEncoder().encode(JSON.stringify(catalog));
}
