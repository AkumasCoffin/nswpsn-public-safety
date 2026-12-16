// Signed node updates: the signer (scripts/sign-node-artifacts.mjs) and the
// API's attachSignatures must agree, and a signature is served only for the
// exact version + sha256 it was made over.

import { describe, it, expect } from 'vitest';
import { generateKeyPairSync, verify } from 'node:crypto';
import { attachSignatures, type Manifest } from '../../../src/api/node-updates.js';
// @ts-expect-error plain .mjs script, no types
import { signManifest, signedMessage } from '../../../scripts/sign-node-artifacts.mjs';

const SHA_A = 'a'.repeat(64);
const SHA_B = 'b'.repeat(64);
const SHA_R = 'c'.repeat(64);

const base = (): Manifest => ({
  _comment: 'x',
  agent: {
    version: '0.2.47',
    urls: { 'linux-amd64': 'https://h/downloads/nodeagent-linux-amd64', 'linux-arm64': 'https://h/downloads/nodeagent-linux-arm64' },
    sha256: { 'linux-amd64': '', 'linux-arm64': '' },
  },
  rdio: {
    version: '6.14.1-beta.7',
    urls: { 'linux-amd64': 'https://github.com/x/rdio-linux' },
    sha256: { 'linux-amd64': SHA_R },
  },
});

const local: Record<string, string> = { 'nodeagent-linux-amd64': SHA_A, 'nodeagent-linux-arm64': SHA_B };
const { privateKey, publicKey } = generateKeyPairSync('ed25519');

describe('node update signatures', () => {
  const doc = signManifest(base(), privateKey, (f: string) => local[f] ?? '');

  it('signs local agent hashes and committed remote hashes', () => {
    expect(doc.signed.agent['linux-amd64'].sha256).toBe(SHA_A);
    expect(doc.signed.rdio['linux-amd64'].sha256).toBe(SHA_R);
    const sig = Buffer.from(doc.signed.agent['linux-amd64'].sig, 'base64');
    expect(verify(null, signedMessage('agent', '0.2.47', 'linux-amd64', SHA_A), publicKey, sig)).toBe(true);
    // Bound to the component name: the same bytes under another component fail.
    expect(verify(null, signedMessage('pager-agent', '0.2.47', 'linux-amd64', SHA_A), publicKey, sig)).toBe(false);
  });

  it('serves a signature only for the version and sha256 it covers', () => {
    const m = base();
    const agent = m.agent as Exclude<Manifest[string], string>;
    agent.sha256['linux-amd64'] = SHA_A;
    agent.sha256['linux-arm64'] = 'd'.repeat(64); // rebuilt since signing
    attachSignatures(m, doc);
    expect(agent.sig?.['linux-amd64']).toBe(doc.signed.agent['linux-amd64'].sig);
    expect(agent.sig?.['linux-arm64']).toBeUndefined();
    expect((m.rdio as Exclude<Manifest[string], string>).sig?.['linux-amd64']).toBeTruthy();
  });

  it('drops signatures made for another version', () => {
    const m = base();
    const agent = m.agent as Exclude<Manifest[string], string>;
    agent.version = '0.2.48';
    agent.sha256['linux-amd64'] = SHA_A;
    attachSignatures(m, doc);
    expect(agent.sig).toBeUndefined();
  });

  it('serves the manifest unsigned when there is no signatures file', () => {
    const m = attachSignatures(base(), null);
    expect((m.agent as Exclude<Manifest[string], string>).sig).toBeUndefined();
  });
});
