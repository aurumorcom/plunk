import {Server} from '@overnightjs/core';
import cookies from 'cookie-parser';
import type {ErrorRequestHandler} from 'express';
import request from 'supertest';
import {afterEach, describe, expect, it, vi} from 'vitest';

import {factories, getPrismaClient} from '../../../../../test/helpers';
import {EmailAccounts} from '../../controllers/EmailAccounts.js';
import {HttpException} from '../../exceptions/index.js';
import {jwt} from '../../middleware/auth.js';
import express from 'express';

const prisma = getPrismaClient();

class OperationsApi extends Server {
  constructor() {
    super();
    this.app.use(cookies());
    this.app.use(express.json());
    this.addControllers([new EmailAccounts()]);
    const errors: ErrorRequestHandler = (error, _req, res, _next) => {
      res.status(error instanceof HttpException ? error.code : 500).json({error: error.message});
    };
    this.app.use(errors);
  }
  get application() { return this.app; }
}

afterEach(() => vi.unstubAllEnvs());

describe('email account diagnostics', () => {
  it('authorizes and bounds diagnostics without returning stored secret or message fields', async () => {
    const {project, user} = await factories.createUserWithProject();
    const {project: foreign, user: outsider} = await factories.createUserWithProject();
    const domain = await factories.createDomain({projectId: project.id, domain: 'diagnostics.fixture.test'});
    const folder = 'synthetic-private-folder';
    const now = Date.now();
    const account = await prisma.emailAccount.create({data: {projectId: project.id, userId: user.id, domainId: domain.id,
      from: 'private-address@diagnostics.fixture.test', status: 'ACTIVE', imapVerifiedAt: new Date(now),
      imapCredentialCiphertext: 'synthetic-private-ciphertext', smtpCredentialCiphertext: 'synthetic-private-smtp',
      imapConfig: {authMethod: 'PASSWORD', host: 'private.fixture.test', port: 993, security: 'TLS',
        username: 'synthetic-private-user', folders: [folder, 'missing-folder']}}});
    await prisma.emailAccountSyncState.create({data: {emailAccountId: account.id, folder, uidValidity: '42',
      lastSuccessfulScanAt: new Date(now - 30_000), leaseExpiresAt: new Date(now + 60_000)}});
    await prisma.inboundMessageReceipt.createMany({data: Array.from({length: 102}, (_, i) => ({emailAccountId: account.id,
      folder, uidValidity: '42', uid: i + 1, providerMessageId: 'synthetic-private-message-id',
      errorCategory: 'synthetic-private-error', status: i === 101 ? 'QUARANTINED' : 'DISCOVERED',
      createdAt: new Date(now - 200_000), updatedAt: new Date(now)}))});
    const contact = await prisma.contact.create({data: {projectId: project.id, email: 'private-recipient@diagnostics.fixture.test'}});
    await prisma.email.create({data: {projectId: project.id, emailAccountId: account.id, contactId: contact.id,
      from: account.from, subject: 'synthetic-private-subject', body: 'synthetic-private-body', sourceType: 'WORKFLOW',
      status: 'SENDING', requiresAccountSmtp: true, smtpOutcome: 'AMBIGUOUS', providerQueueId: 'synthetic-private-queue-id'}});
    const api = request(new OperationsApi().application);
    const route = `/email-accounts/${account.id}/diagnostics`;
    await api.get(route).expect(401);
    await api.get(route).set('Cookie', `next_token=${jwt.sign(outsider.id)}`).set('X-Project-Id', foreign.id).expect(404);
    vi.stubEnv('EMAIL_ACCOUNT_IMAP_JOBS_ENABLED', 'true');
    const response = await api.get(route).set('Cookie', `next_token=${jwt.sign(user.id)}`).set('X-Project-Id', project.id)
      .expect('Cache-Control', 'no-store').expect(200);
    expect(response.body.flags).toEqual({imapJobs: true});
    expect(response.body).toMatchObject({sampleLimit: 100,
      folders: [{slot: 1, lastScanAgeSeconds: expect.any(Number), leaseActive: true}, {slot: 2, lastScanAgeSeconds: null, leaseActive: false}],
      pendingReceipts: {count: 100, truncated: true, oldestAgeSeconds: expect.any(Number)},
      recentQuarantinedReceipts: {count: 1, truncated: false, windowSeconds: 3600},
      ambiguousSubmissions: {count: 1, truncated: false, oldestHeldAgeSeconds: expect.any(Number)}});
    expect(response.body.pendingReceipts.oldestAgeSeconds).toBeGreaterThanOrEqual(200);
    for (const secret of [folder, 'missing-folder', 'synthetic-private-', 'private.fixture.test', 'private-address', 'private-recipient']) {
      expect(response.text).not.toContain(secret);
    }
  });

});
