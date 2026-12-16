import { execFileSync } from 'node:child_process';
import { chmodSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { delimiter, dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';

// Runs scripts/release.mjs publish against a stand-in `npm` that answers `view` from REGISTRY and records each publish.
const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const script = join(root, 'scripts/release.mjs');
const { version } = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'));
const [major, minor, patch] = version.split('.').map(Number);

const STAND_IN = `#!${process.execPath}
const { appendFileSync } = require('node:fs');
const [command, ...args] = process.argv.slice(2);
const registry = JSON.parse(process.env.REGISTRY);
if (command === 'publish') {
  appendFileSync(process.env.PUBLISHED, args[args.indexOf('--tag') + 1] + '\\n');
} else if (registry === 'down') {
  process.stdout.write(JSON.stringify({ error: { code: 'ECONNRESET' } }));
  process.exit(1);
} else if (registry === null) {
  process.stdout.write(JSON.stringify({ error: { code: 'E404' } }));
  process.exit(1);
} else if (args.includes('versions')) {
  // As npm does: one version alone is a string.
  process.stdout.write(JSON.stringify(registry.length === 1 ? registry[0] : registry));
}
`;

let dir;
beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), 'release-dist-tag-'));
  writeFileSync(join(dir, 'npm'), STAND_IN);
  chmodSync(join(dir, 'npm'), 0o755);
  writeFileSync(join(dir, 'published'), '');
  const manifests = [
    join(root, 'package.json'),
    ...['packages', 'packages/relay-quic/npm'].flatMap((parent) =>
      readdirSync(join(root, parent)).map((name) => join(root, parent, name, 'package.json')),
    ),
  ];
  for (const path of manifests) {
    const { name } = JSON.parse(readFileSync(path, 'utf8'));
    writeFileSync(join(dir, `${name.replace(/^@/, '').replace('/', '-')}-${version}.tgz`), '');
  }
});
afterEach(() => rmSync(dir, { recursive: true, force: true }));

/** The dist-tags the packages went to, given what the registry has of each. */
function tags(registry) {
  execFileSync(process.execPath, [script, 'publish', dir], {
    env: {
      ...process.env,
      PATH: `${dir}${delimiter}${process.env.PATH}`,
      REGISTRY: JSON.stringify(registry),
      PUBLISHED: join(dir, 'published'),
    },
    stdio: 'pipe',
  });
  return [...new Set(published())];
}
const published = () => readFileSync(join(dir, 'published'), 'utf8').split('\n').filter(Boolean);

describe.skipIf(process.platform === 'win32' || version.includes('-'))('release.mjs publish, the dist-tag', () => {
  const line = `latest-${major}.${minor}`;

  it.each([
    ['a package never published', null, 'latest'],
    ['only lower versions', ['0.0.0', '0.0.9'], 'latest'],
    ['one lower version', ['0.0.0'], 'latest'],
    ['a higher minor', ['0.0.0', `${major}.${minor + 1}.0`], line],
    ['a higher major alone', [`${major + 1}.0.0`], line],
    ['a higher patch', [`${major}.${minor}.${patch + 10}`], line],
    ['only a higher prerelease', ['0.0.0', `${major}.${minor + 1}.0-rc.1`], 'latest'],
  ])('%s', (_, registry, tag) => {
    expect(tags(registry)).toEqual([tag]);
  });

  it('publishes nothing when the registry cannot say which versions exist', () => {
    expect(() => tags('down')).toThrow();
    expect(published()).toEqual([]);
  });
});
