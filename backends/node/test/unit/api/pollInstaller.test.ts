/**
 * The poll node's Linux installer: no radio parts, the poll agent binary, a
 * locked-down unit, and the enrolment code written into the config.
 */
import { describe, it, expect } from 'vitest';
import { execFileSync } from 'node:child_process';
import { writeFileSync, mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { _pollLinuxInstaller } from '../../../src/api/feeder.js';

const script = _pollLinuxInstaller('enrol-code-123');

describe('poll node installer', () => {
  it('is valid bash', () => {
    const dir = mkdtempSync(join(tmpdir(), 'poll-inst-'));
    const f = join(dir, 'install.sh');
    writeFileSync(f, script);
    expect(() => execFileSync('bash', ['-n', f])).not.toThrow();
  });

  it('fetches the poll agent for this machine and checks its sha256', () => {
    expect(script).toContain('nodeagent-poll-linux-${ARCH}');
    expect(script).toContain('.sha256');
    expect(script).toContain('checksum mismatch');
  });

  it('writes kind poll and the enrolment code into the config', () => {
    expect(script).toContain('kind: "poll"');
    expect(script).toContain("ENROL_CODE='enrol-code-123'");
  });

  it('installs nothing radio-related', () => {
    expect(script).not.toMatch(/dump1090|rtl-sdr|udev|sdrtrunk|rdio/i);
  });

  it('runs the agent unprivileged under a hardened unit', () => {
    expect(script).toContain('User=nswpsn-node');
    expect(script).toContain('NoNewPrivileges=true');
    expect(script).toContain('ProtectSystem=strict');
    expect(script).toContain('PrivateDevices=true');
    expect(script).toContain('RestartPreventExitStatus=66');
  });
});
