#!/usr/bin/env node
/**
 * Sign the node update artifacts with the publisher's ed25519 key.
 *
 * Node agents built with a public key (deploy.sh passes it in with -ldflags)
 * refuse any update whose manifest entry does not carry a valid signature from
 * the matching private key. The sha256 in the manifest already pins the bytes;
 * the signature pins the sha256 to the publisher, so someone who can change
 * what the API serves (but does not hold the key) cannot push a binary to
 * every node.
 *
 * What is signed, per component and platform:
 *
 *   ausaware-node-update-v1|<component>|<version>|<platform>|<sha256 lower hex>
 *
 * <component> is the key in node-versions.json ("agent", "pager-agent",
 * "adsb-agent", "poll-agent", "sdrtrunk", "rdio"), so a radio agent's signature can't be
 * replayed for a pager node even though both are served as "agent".
 *
 * The sha256 is the hash of the file in the downloads dir when one is there
 * (the agents), otherwise the hash committed in node-versions.json (sdrtrunk
 * and rdio, hosted on GitHub). Output: <downloads>/node-signatures.json, which
 * the API reads and folds into /api/node-updates/manifest as a `sig` map.
 *
 * Usage (on the web host, as the user that can read the key):
 *   node scripts/sign-node-artifacts.mjs                 sign (deploy.sh runs this)
 *   node scripts/sign-node-artifacts.mjs --public-key    print the public key (base64)
 *   node scripts/sign-node-artifacts.mjs --generate-key  create the key (once; refuses to overwrite)
 *
 * The key file defaults to /root/.ausaware/node-signing.key; set
 * NODE_SIGNING_KEY_FILE to use another path. NODE_DOWNLOADS_DIR is resolved the
 * same way as the API does (relative to backends/node).
 */
import {
  createHash,
  createPrivateKey,
  createPublicKey,
  generateKeyPairSync,
  sign,
} from 'node:crypto';
import {
  existsSync,
  mkdirSync,
  readFileSync,
  renameSync,
  writeFileSync,
  chmodSync,
} from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

export const SIG_PREFIX = 'ausaware-node-update-v1';
export const DEFAULT_KEY_FILE = '/root/.ausaware/node-signing.key';

const HERE = path.dirname(fileURLToPath(import.meta.url));
const BACKEND_DIR = path.resolve(HERE, '..');

/** The exact bytes signed for one artifact. Keep in step with the Go agents. */
export function signedMessage(component, version, platform, sha256) {
  return Buffer.from(
    [SIG_PREFIX, component, version.trim(), platform, sha256.trim().toLowerCase()].join('|'),
    'utf8',
  );
}

/** Raw 32-byte ed25519 public key as standard base64 (what the agents embed). */
export function publicKeyBase64(privateKey) {
  const jwk = createPublicKey(privateKey).export({ format: 'jwk' });
  return Buffer.from(jwk.x, 'base64url').toString('base64');
}

function sha256File(p) {
  return createHash('sha256').update(readFileSync(p)).digest('hex');
}

/**
 * Build the signatures document for a manifest. `localSha(filename)` returns
 * the sha256 of that file in the downloads dir, or '' when it isn't there.
 */
export function signManifest(manifest, privateKey, localSha) {
  const signed = {};
  for (const [component, spec] of Object.entries(manifest)) {
    if (!spec || typeof spec !== 'object' || !spec.urls) continue;
    const version = String(spec.version ?? '').trim();
    if (!version) continue;
    const entry = { version };
    for (const [platform, url] of Object.entries(spec.urls)) {
      const filename = String(url).split('/').pop() ?? '';
      const sha = (filename && localSha(filename)) || String(spec.sha256?.[platform] ?? '').trim();
      if (!/^[0-9a-fA-F]{64}$/.test(sha)) continue;
      const sig = sign(null, signedMessage(component, version, platform, sha), privateKey);
      entry[platform] = { sha256: sha.toLowerCase(), sig: sig.toString('base64') };
    }
    signed[component] = entry;
  }
  return { v: 1, publicKey: publicKeyBase64(privateKey), signed };
}

function keyFile() {
  return process.env.NODE_SIGNING_KEY_FILE || DEFAULT_KEY_FILE;
}

function downloadsDir() {
  const d = process.env.NODE_DOWNLOADS_DIR || '../../downloads';
  return path.isAbsolute(d) ? d : path.resolve(BACKEND_DIR, d);
}

function loadKey() {
  const f = keyFile();
  if (!existsSync(f)) {
    throw new Error(`signing key not found at ${f} (create it with --generate-key)`);
  }
  return createPrivateKey(readFileSync(f));
}

function main(argv) {
  if (argv.includes('--generate-key')) {
    const f = keyFile();
    if (existsSync(f)) throw new Error(`${f} already exists; refusing to overwrite it`);
    mkdirSync(path.dirname(f), { recursive: true, mode: 0o700 });
    const { privateKey } = generateKeyPairSync('ed25519');
    writeFileSync(f, privateKey.export({ format: 'pem', type: 'pkcs8' }), { mode: 0o600, flag: 'wx' });
    chmodSync(f, 0o600);
    console.log(`[sign] key written to ${f}`);
    console.log(`[sign] public key: ${publicKeyBase64(privateKey)}`);
    console.log('[sign] back the key up somewhere offline: losing it means nodes need a manual reinstall.');
    return;
  }

  const key = loadKey();
  if (argv.includes('--public-key')) {
    process.stdout.write(publicKeyBase64(key));
    return;
  }

  const manifestPath = path.join(BACKEND_DIR, 'assets', 'node-versions.json');
  const manifest = JSON.parse(readFileSync(manifestPath, 'utf8'));
  const dir = downloadsDir();
  const localSha = (filename) => {
    const p = path.join(dir, filename);
    return existsSync(p) ? sha256File(p) : '';
  };
  const doc = signManifest(manifest, key, localSha);
  mkdirSync(dir, { recursive: true });
  const out = path.join(dir, 'node-signatures.json');
  const tmp = `${out}.tmp`;
  writeFileSync(tmp, `${JSON.stringify(doc, null, 2)}\n`, { mode: 0o644 });
  renameSync(tmp, out);
  const count = Object.values(doc.signed).reduce(
    (n, e) => n + Object.keys(e).filter((k) => k !== 'version').length,
    0,
  );
  console.log(`[sign] signed ${count} artifact(s) into ${out}`);
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  try {
    main(process.argv.slice(2));
  } catch (err) {
    console.error(`[sign] ${err instanceof Error ? err.message : String(err)}`);
    process.exit(1);
  }
}
