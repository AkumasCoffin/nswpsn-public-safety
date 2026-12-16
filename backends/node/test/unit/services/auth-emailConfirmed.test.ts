import { describe, it, expect, vi, beforeEach } from 'vitest';

vi.mock('../../../src/lib/log.js', () => ({ log: { info: vi.fn(), warn: vi.fn(), error: vi.fn() } }));
const cfg: Record<string, string | undefined> = { SUPABASE_URL: 'https://sb.example', SUPABASE_SERVICE_ROLE_KEY: 'svc' };
vi.mock('../../../src/config.js', () => ({ config: cfg }));
const fetchMock = vi.fn();
vi.stubGlobal('fetch', fetchMock);
const { emailConfirmedByProvider, _resetEmailConfirmedCache } = await import('../../../src/services/auth/emailConfirmed.js');

const user = (u: Record<string, unknown>) => ({ ok: true, status: 200, json: async () => u });

beforeEach(() => {
  fetchMock.mockReset();
  _resetEmailConfirmedCache();
  cfg.SUPABASE_SERVICE_ROLE_KEY = 'svc';
});

describe('emailConfirmedByProvider', () => {
  it('is true only when Supabase confirmed this exact address', async () => {
    fetchMock.mockResolvedValue(user({ email: 'Me@Example.com', email_confirmed_at: '2026-12-01T00:00:00Z' }));
    expect(await emailConfirmedByProvider('u1', 'me@example.com')).toBe(true);
    expect(fetchMock.mock.calls[0]![0]).toBe('https://sb.example/auth/v1/admin/users/u1');
  });
  it('is false for an unconfirmed account, whatever its metadata says', async () => {
    fetchMock.mockResolvedValue(user({ email: 'me@example.com', email_confirmed_at: null, user_metadata: { email_verified: true } }));
    expect(await emailConfirmedByProvider('u1', 'me@example.com')).toBe(false);
  });
  it('is false when the account holds a different address', async () => {
    fetchMock.mockResolvedValue(user({ email: 'other@example.com', email_confirmed_at: '2026-12-01T00:00:00Z' }));
    expect(await emailConfirmedByProvider('u1', 'me@example.com')).toBe(false);
  });
  it('fails closed without a service key or when Supabase errors', async () => {
    cfg.SUPABASE_SERVICE_ROLE_KEY = undefined;
    expect(await emailConfirmedByProvider('u1', 'me@example.com')).toBe(false);
    expect(fetchMock).not.toHaveBeenCalled();
    cfg.SUPABASE_SERVICE_ROLE_KEY = 'svc';
    fetchMock.mockResolvedValue({ ok: false, status: 500, json: async () => ({}) });
    expect(await emailConfirmedByProvider('u1', 'me@example.com')).toBe(false);
    fetchMock.mockRejectedValue(new Error('down'));
    expect(await emailConfirmedByProvider('u1', 'me@example.com')).toBe(false);
  });
});
