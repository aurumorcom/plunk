import {beforeEach, describe, expect, it, vi} from 'vitest';

const db = vi.hoisted(() => ({
  findFirst: vi.fn(),
  findFirstOrThrow: vi.fn(),
  updateMany: vi.fn(),
}));

const sync = vi.hoisted(() => ({updateMany: vi.fn(), findFirst: vi.fn()}));
const email = vi.hoisted(() => ({findFirst: vi.fn(), updateMany: vi.fn()}));
vi.mock('../../database/prisma.js', () => {
  const tx = {emailAccount: db, emailAccountSyncState: sync, email, $queryRaw: vi.fn().mockResolvedValue([])};
  return {prisma: {...tx, email, $transaction: (work: (dbTx: typeof tx) => Promise<unknown>) => work(tx)}};
});
vi.mock('../../app/constants.js', () => ({EMAIL_ACCOUNT_ENCRYPTION_KEY: 'ab'.repeat(32)}));
const smtp = vi.hoisted(() => ({createTransport: vi.fn(), verify: vi.fn(), sendMail: vi.fn(), close: vi.fn()}));
const imap = vi.hoisted(() => ({connect: vi.fn(), close: vi.fn(), on: vi.fn(), mailboxOpen: vi.fn(), options: vi.fn(), idle: vi.fn(), capabilities: new Map()}));
vi.mock('nodemailer', () => ({default: {createTransport: smtp.createTransport}}));
vi.mock('imapflow', () => ({ImapFlow: class {
  constructor(options: unknown) { imap.options(options); }
  connect = imap.connect;
  close = imap.close;
  on = imap.on;
  mailboxOpen = imap.mailboxOpen;
  idle = imap.idle;
  capabilities = imap.capabilities;
}}));

import {decryptCredential, EmailAccountService} from '../EmailAccountService.js';

const verified = new Date('2026-01-01T00:00:00Z');
const smtpConfig = {host: 'smtp.example.com', port: 465, security: 'TLS', username: 'private-user', authMethod: 'PASSWORD'};
const account = {
  id: 'account-1', projectId: 'project-1', status: 'ACTIVE', updatedAt: verified,
  smtpConfig, imapConfig: {...smtpConfig, host: 'imap.example.com'},
  smtpCredentialCiphertext: 'old-smtp', imapCredentialCiphertext: 'old-imap',
  smtpCredentialKeyVersion: 'v1', imapCredentialKeyVersion: 'v1',
  smtpVerifiedAt: verified, imapVerifiedAt: verified, inboundEnabled: true,
};

describe('EmailAccount credential lifecycle', () => {
  beforeEach(() => {
    vi.resetAllMocks();
    db.findFirst.mockResolvedValue(account);
    db.updateMany.mockResolvedValue({count: 1});
    db.findFirstOrThrow.mockResolvedValue(account);
  });

  it('encrypts a replacement and invalidates the affected probe', async () => {
    await EmailAccountService.update(account.projectId, account.id, {smtpPassword: 'replacement'});
    const {where, data} = db.updateMany.mock.calls[0]![0];
    expect(where).toMatchObject({id: account.id, projectId: account.projectId, updatedAt: verified});
    expect(data).toMatchObject({smtpVerifiedAt: null, status: 'REQUIRES_SETUP', smtpCredentialKeyVersion: 'v1'});
    expect(data).not.toHaveProperty('imapVerifiedAt');
    expect(data.smtpCredentialCiphertext).not.toContain('replacement');
    expect(decryptCredential(data.smtpCredentialCiphertext)).toBe('replacement');
  });

  it('does not reuse the previous credential when changing an endpoint', async () => {
    await EmailAccountService.update(account.projectId, account.id, {smtp: {...smtpConfig, host: 'new.example.com'}});
    expect(db.updateMany.mock.calls[0]![0].data).toMatchObject({
      smtpCredentialCiphertext: null, smtpCredentialKeyVersion: null, smtpVerifiedAt: null,
    });
  });

  it('preserves a manual pause when revoking credentials', async () => {
    db.findFirst.mockResolvedValue({...account, status: 'PAUSED'});
    await EmailAccountService.update(account.projectId, account.id, {imapPassword: null});
    const {data} = db.updateMany.mock.calls[0]![0];
    expect(data).toMatchObject({imapCredentialCiphertext: null, imapCredentialKeyVersion: null, imapVerifiedAt: null});
    expect(data).not.toHaveProperty('status');
    expect(sync.updateMany).toHaveBeenCalledWith({
      where: {emailAccountId: account.id, leaseExpiresAt: {not: null}}, data: {leaseExpiresAt: null},
    });
  });

  it('rejects activation combined with replacement or revocation', async () => {
    await expect(EmailAccountService.update(account.projectId, account.id, {status: 'ACTIVE', smtpPassword: null})).rejects.toThrow('probes');
    expect(db.updateMany).not.toHaveBeenCalled();
  });

  it('rejects an activation if another write changed the observed account', async () => {
    db.updateMany.mockResolvedValue({count: 0});
    await expect(EmailAccountService.update(account.projectId, account.id, {status: 'ACTIVE'})).rejects.toThrow('concurrently');
  });

  it('removes the account from use without deleting message attribution', async () => {
    await EmailAccountService.remove(account.projectId, account.id);
    expect(db.updateMany).toHaveBeenCalledWith({
      where: {id: account.id, projectId: account.projectId},
      data: {
        status: 'PAUSED', statusReason: 'ACCOUNT_REMOVED', inboundEnabled: false,
        smtpCredentialCiphertext: null, smtpCredentialKeyVersion: null, smtpVerifiedAt: null, smtpAuthorizedAt: null,
        imapCredentialCiphertext: null, imapCredentialKeyVersion: null, imapVerifiedAt: null,
      },
    });
    db.findFirst.mockResolvedValue({...account, statusReason: 'ACCOUNT_REMOVED'});
    await expect(EmailAccountService.update(account.projectId, account.id, {status: 'ACTIVE'})).rejects.toThrow(/email account/i);
  });

  it('refuses an unapproved mail host without opening a connection', async () => {
    vi.stubEnv('EMAIL_ACCOUNT_ALLOWED_MAIL_HOSTS', 'other.example.com');
    try {
      await expect(EmailAccountService.probe(account.projectId, account.id, 'smtp')).rejects.toThrow('not allowed');
      expect(smtp.createTransport).not.toHaveBeenCalled();
    } finally {
      vi.unstubAllEnvs();
    }
  });

  it('requires STARTTLS on an SMTP submission probe and discards the client', async () => {
    vi.stubEnv('EMAIL_ACCOUNT_ALLOWED_MAIL_HOSTS', smtpConfig.host);
    try {
      await EmailAccountService.update(account.projectId, account.id, {smtpPassword: 'test-password'});
      db.findFirst.mockResolvedValue({...account,
        smtpConfig: {...smtpConfig, port: 587, security: 'STARTTLS'},
        smtpCredentialCiphertext: db.updateMany.mock.calls[0]![0].data.smtpCredentialCiphertext,
      });
      smtp.createTransport.mockReturnValue(smtp);
      smtp.verify.mockResolvedValue(true);
      await expect(EmailAccountService.probe(account.projectId, account.id, 'smtp')).resolves.toMatchObject({ok: true});
      expect(smtp.createTransport).toHaveBeenCalledWith(expect.objectContaining({secure: false, requireTLS: true,
        tls: {servername: smtpConfig.host, rejectUnauthorized: true, minVersion: 'TLSv1.2'},
      }));
      expect(smtp.close).toHaveBeenCalledOnce();
    } finally {
      vi.unstubAllEnvs();
    }
  });

  it('clears stale SMTP readiness without exposing a server error', async () => {
    vi.stubEnv('EMAIL_ACCOUNT_ALLOWED_MAIL_HOSTS', smtpConfig.host);
    try {
      await EmailAccountService.update(account.projectId, account.id, {smtpPassword: 'test-password'});
      const {data} = db.updateMany.mock.calls[0]![0];
      db.findFirst.mockResolvedValue({...account, smtpCredentialCiphertext: data.smtpCredentialCiphertext});
      smtp.createTransport.mockReturnValue(smtp);
      smtp.verify.mockRejectedValue(new Error('server transcript with test-password'));
      await expect(EmailAccountService.probe(account.projectId, account.id, 'smtp')).resolves.toEqual({
        ok: false, reason: 'CONNECTION_PROBE_FAILED',
      });
      expect(db.updateMany.mock.lastCall?.[0].data).toEqual({
        smtpVerifiedAt: null, smtpAuthorizedAt: null, status: 'REQUIRES_SETUP', statusReason: 'CONNECTION_PROBE_FAILED',
      });
      expect(smtp.close).toHaveBeenCalledOnce();
    } finally {
      vi.unstubAllEnvs();
    }
  });

  it('opens IMAP folders read-only without enabling IDLE or fetching messages', async () => {
    vi.stubEnv('EMAIL_ACCOUNT_ALLOWED_MAIL_HOSTS', 'imap.example.com');
    try {
      await EmailAccountService.update(account.projectId, account.id, {imapPassword: 'test-password'});
      db.findFirst.mockResolvedValue({...account,
        imapConfig: {...smtpConfig, host: 'imap.example.com', port: 993},
        imapCredentialCiphertext: db.updateMany.mock.calls[0]![0].data.imapCredentialCiphertext,
      });
      imap.mailboxOpen.mockResolvedValue({uidValidity: 1n});
      await expect(EmailAccountService.probe(account.projectId, account.id, 'imap')).resolves.toMatchObject({ok: true});
      expect(imap.options).toHaveBeenCalledWith(expect.objectContaining({secure: true, doSTARTTLS: false, disableAutoIdle: true}));
      expect(imap.mailboxOpen).toHaveBeenCalledWith('INBOX', {readOnly: true});
      expect(imap.close).toHaveBeenCalledOnce();
    } finally {
      vi.unstubAllEnvs();
    }
  });

  it('does not open SMTP when the claimed message does not match the account sender', async () => {
    email.findFirst.mockResolvedValue({from: 'different@example.com', emailAccount: {from: 'mail@example.com'}});
    await expect(EmailAccountService.submitClaimedEmail(account.projectId, 'email-1')).resolves.toEqual({
      state: 'BLOCKED', reason: 'SMTP_MESSAGE_OR_ACCOUNT_INVALID',
    });
    expect(smtp.createTransport).not.toHaveBeenCalled();
  });

  it('reports SMTP acceptance separately from an uncertain connection failure', async () => {
    vi.stubEnv('EMAIL_ACCOUNT_ALLOWED_MAIL_HOSTS', smtpConfig.host);
    try {
      await EmailAccountService.update(account.projectId, account.id, {smtpPassword: 'test-password'});
      email.findFirst.mockResolvedValue({
        from: 'mail@example.com', fromName: 'Sender', replyTo: null, subject: 'Hello', body: '<p>Hello</p>',
        rfcMessageId: '<email-1@example.com>', contact: {email: 'recipient@example.com'},
        emailAccount: {from: 'mail@example.com', replyTo: null, smtpConfig: {...smtpConfig, username: 'mail@example.com'},
          smtpCredentialCiphertext: db.updateMany.mock.lastCall?.[0].data.smtpCredentialCiphertext},
      });
      smtp.createTransport.mockReturnValue(smtp);
      email.updateMany.mockResolvedValueOnce({count: 0});
      await expect(EmailAccountService.submitClaimedEmail(account.projectId, 'email-1')).resolves.toEqual({
        state: 'BLOCKED', reason: 'SMTP_SUBMISSION_FENCE_DENIED',
      });
      expect(smtp.sendMail).not.toHaveBeenCalled();
      email.updateMany.mockResolvedValue({count: 1});
      smtp.sendMail.mockResolvedValueOnce({accepted: ['recipient@example.com'], response: '250 2.0.0 OK: queued as fixture-123'});
      await expect(EmailAccountService.submitClaimedEmail(account.projectId, 'email-1')).resolves.toEqual({
        state: 'ACCEPTED_BY_SMTP', providerQueueId: 'fixture-123',
      });
      expect(smtp.sendMail).toHaveBeenCalledWith(expect.objectContaining({
        envelope: {from: 'mail@example.com', to: ['recipient@example.com']}, messageId: '<email-1@example.com>',
      }));
      smtp.sendMail.mockRejectedValueOnce(new Error('Disconnected after DATA'));
      await expect(EmailAccountService.submitClaimedEmail(account.projectId, 'email-1')).resolves.toEqual({state: 'AMBIGUOUS'});
      expect(smtp.sendMail).toHaveBeenCalledTimes(2);
    } finally {
      vi.unstubAllEnvs();
    }
  });

  it.each(['notification', 'lost lease', 'shutdown', 'no IDLE'] as const)('closes and releases the folder after %s', async reason => {
    vi.useFakeTimers();
    vi.stubEnv('EMAIL_ACCOUNT_ALLOWED_MAIL_HOSTS', 'imap.example.com');
    const lease = vi.spyOn(EmailAccountService, 'acquireImapLease').mockResolvedValue({generation: 3, expiresAt: new Date()});
    const renew = vi.spyOn(EmailAccountService, 'renewImapLease').mockResolvedValue(null);
    const release = vi.spyOn(EmailAccountService, 'releaseImapLease').mockImplementation(async () => {
      expect(imap.close).toHaveBeenCalled();
      return true;
    });
    try {
      await EmailAccountService.update(account.projectId, account.id, {imapPassword: 'test-password'});
      sync.findFirst.mockResolvedValue({emailAccount: {imapConfig: {...smtpConfig, host: 'imap.example.com', port: 993},
        imapCredentialCiphertext: db.updateMany.mock.lastCall?.[0].data.imapCredentialCiphertext}});
      if (reason !== 'no IDLE') imap.capabilities.set('IDLE', true);
      imap.idle.mockImplementation(() => new Promise(() => {}));
      const controller = new AbortController();
      const observation = EmailAccountService.observeImapFolder(account.projectId, account.id, 'INBOX', controller.signal);
      await vi.advanceTimersByTimeAsync(0);
      if (reason === 'notification') imap.on.mock.calls.find(([event]) => event === 'exists')?.[1]();
      if (reason === 'lost lease') await vi.advanceTimersByTimeAsync(10000);
      if (reason === 'shutdown') controller.abort();
      await expect(observation).resolves.toBe(reason !== 'shutdown');
      expect(imap.idle).toHaveBeenCalledTimes(reason === 'no IDLE' ? 0 : 1);
      expect(release).toHaveBeenCalledExactlyOnceWith(account.projectId, account.id, 'INBOX', 3);
      expect(renew).toHaveBeenCalledTimes(reason === 'lost lease' ? 1 : 0);
    } finally {
      imap.capabilities.clear();
      lease.mockRestore();
      renew.mockRestore();
      release.mockRestore();
      vi.unstubAllEnvs();
      vi.useRealTimers();
    }
  });

  it('redacts credentials, internal transport details, and key versions', async () => {
    const result = await EmailAccountService.get(account.projectId, account.id);
    expect(result).toMatchObject({smtpConfigured: true, smtp: {authMethod: 'PASSWORD', username: '********'}});
    expect(JSON.stringify(result)).not.toMatch(/private-user|smtp\.example\.com|old-smtp|KeyVersion/);
  });
});
