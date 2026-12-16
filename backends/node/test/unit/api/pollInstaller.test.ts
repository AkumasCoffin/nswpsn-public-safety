/**
 * The poll node's Linux installer: no radio parts, the poll agent binary, a
 * locked-down unit, and the enrolment code written into the config.
 */
import { describe, it, expect } from 'vitest';
import { execFileSync } from 'node:child_process';
import { writeFileSync, mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { _pollLinuxInstaller, _windowsInstaller } from '../../../src/api/feeder.js';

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
    expect(script).toContain('User=nswpsn-poll');
    expect(script).toContain('NoNewPrivileges=true');
    expect(script).toContain('ProtectSystem=strict');
    expect(script).toContain('PrivateDevices=true');
    expect(script).toContain('RestartPreventExitStatus=66');
  });

  it('uses its own service, user and folders, so another node on the machine survives', () => {
    // Radio, pager and ADS-B all install as nswpsn-node; reusing that would
    // replace them and carry over their install id.
    const code = script.split('\n').filter((l) => !l.trimStart().startsWith('#')).join('\n');
    expect(code).not.toMatch(/nswpsn-node\b(?!-)/);
    expect(script).toContain('/etc/systemd/system/nswpsn-poll-node.service');
    expect(script).toContain('/etc/nswpsn-poll-node/agent.yaml');
    expect(script).toContain('/var/lib/nswpsn-poll-node');
  });
});

describe('poll node Windows installer', () => {
  const ps = _windowsInstaller('enrol-code-123', 'poll');
  it('uses its own folders and service', () => {
    expect(ps).toContain("Join-Path $env:ProgramFiles 'AusAware Poll Node'");
    expect(ps).toContain("Join-Path $env:ProgramData 'AusAware Poll Node'");
    expect(ps).toContain("Get-Service -Name 'nswpsn-poll-node'");
    expect(ps).not.toContain("'NSWPSN Node'");
    expect(ps).not.toContain("'nswpsn-node'");
  });
  it('leaves the radio installer as it was', () => {
    const radio = _windowsInstaller('enrol-code-123', 'radio');
    expect(radio).toContain("Join-Path $env:ProgramFiles 'NSWPSN Node'");
    expect(radio).not.toContain('Poll');
  });
});
