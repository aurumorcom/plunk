import {describe, expect, it} from 'vitest';

import {AgentSchemas, CallbackSchemas, EmailAccountSchemas} from '../index.js';

describe('cold email API schemas', () => {
  it('normalizes sender addresses and rejects unbounded account settings', () => {
    const value = EmailAccountSchemas.create.parse({
      from: 'Alex@Example.com',
      userId: '00000000-0000-4000-8000-000000000001',
      domainId: '00000000-0000-4000-8000-000000000002',
      dailyLimit: 40,
    });
    expect(value.from).toBe('alex@example.com');
    expect(() => EmailAccountSchemas.create.parse({from: 'nope', userId: 'x', domainId: 'y'})).toThrow();
  });

  it('distinguishes omitted, replaced, and revoked transport credentials', () => {
    expect(EmailAccountSchemas.update.parse({fromName: 'Alex'})).not.toHaveProperty('smtpPassword');
    expect(EmailAccountSchemas.update.parse({smtpPassword: 'new-app-password', imapPassword: null})).toEqual({
      smtpPassword: 'new-app-password', imapPassword: null,
    });
    expect(EmailAccountSchemas.update.safeParse({smtpPassword: ''}).success).toBe(false);
    expect(EmailAccountSchemas.update.safeParse({smtpCredentialCiphertext: 'not-a-writeable-field'}).success).toBe(false);
  });

  it('validates replacement transport settings', () => {
    const imap = {host: 'imap.example.com', port: 993, security: 'TLS', username: 'alex', authMethod: 'PASSWORD'};
    expect(EmailAccountSchemas.update.parse({imap}).imap?.folders).toEqual(['INBOX']);
    expect(EmailAccountSchemas.update.safeParse({imap: {...imap, folders: []}}).success).toBe(false);
    expect(EmailAccountSchemas.update.safeParse({imap: {...imap, security: 'NONE'}}).success).toBe(false);
  });

  it('bounds Agent configuration', () => {
    expect(AgentSchemas.create.parse({name: 'research', url: 'https://agent.example/run'}).timeoutSeconds).toBe(1800);
    expect(() => AgentSchemas.create.parse({name: 'x', url: 'not-a-url', timeoutSeconds: 5})).toThrow();
  });

  it('requires versioned terminal callback identity and completed copy', () => {
    const common = {version: 1, success: true, type: 'completed', eventId: 'event-12345678', idempotencyKey: 'job-12345678'} as const;
    expect(() => CallbackSchemas.agentReturn.parse(common)).toThrow();
    expect(CallbackSchemas.agentReturn.parse({...common, data: {subject: 'Hello', body: '<p>Hi</p>'}}).success).toBe(true);
  });
});
