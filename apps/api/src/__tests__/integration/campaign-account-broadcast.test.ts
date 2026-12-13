import {Server} from '@overnightjs/core';
import cookies from 'cookie-parser';
import express, {type ErrorRequestHandler} from 'express';
import {createHmac, randomUUID} from 'node:crypto';
import nodemailer from 'nodemailer';
import request from 'supertest';
import {afterEach, describe, expect, it, vi} from 'vitest';

import {factories, getPrismaClient} from '../../../../../test/helpers';
import {Callbacks} from '../../controllers/Callbacks.js';
import {Campaigns} from '../../controllers/Campaigns.js';
import {HttpException} from '../../exceptions/index.js';
import {processEmailJob} from '../../jobs/email-processor.js';
import {requeueOverdueScheduledEmails} from '../../jobs/scheduled-email-sweep-processor.js';
import {AgentService} from '../../services/AgentService.js';
import {CampaignService} from '../../services/CampaignService.js';
import {EmailAccountService} from '../../services/EmailAccountService.js';
import {EmailService} from '../../services/EmailService.js';
import {QueueService} from '../../services/QueueService.js';

vi.mock('../../app/constants.js', async importOriginal => ({
  ...await importOriginal<typeof import('../../app/constants.js')>(), AGENTS_ENABLED: true, EMAIL_ACCOUNT_ENCRYPTION_KEY: 'ab'.repeat(32),
}));

const prisma = getPrismaClient();
const host = 'smtp.fixture.test';

async function seed() {
  vi.stubEnv('EMAIL_ACCOUNT_ALLOWED_MAIL_HOSTS', host);
  const {project, user} = await factories.createUserWithProject();
  const projectId = project.id;
  const domain = await factories.createDomain({projectId, domain: 'sender.fixture.test'});
  const addAccount = async (name: string, dailyLimit = 1) => {
    const from = `${name}@${domain.domain}`;
    const account = await prisma.emailAccount.create({data: {projectId, userId: user.id, domainId: domain.id,
      from, fromName: name, dailyLimit, inboundEnabled: false}});
    await EmailAccountService.update(projectId, account.id, {smtp: {host, port: 465, security: 'TLS',
      authMethod: 'PASSWORD', username: from}, smtpPassword: 'fixture-only-password'});
    await prisma.emailAccount.update({where: {id: account.id}, data: {status: 'ACTIVE', smtpVerifiedAt: new Date()}});
    await EmailAccountService.authorizeSmtpSender(projectId, account.id, user.id);
    return account;
  };
  const contact = (name: string) => prisma.contact.create({data: {projectId, email: `${name}@recipient.fixture.test`, subscribed: true}});
  const campaign = await prisma.campaign.create({data: {projectId, name: 'Synthetic broadcast',
    from: 'unused@sender.fixture.test', subject: 'Fallback subject', body: '<p>Fallback copy</p>'}});
  const emails = () => prisma.email.findMany({where: {campaignId: campaign.id}, orderBy: {contactId: 'asc'}});
  const current = () => CampaignService.get(projectId, campaign.id);
  const run = () => CampaignService.advanceBroadcast(projectId, campaign.id);
  const send = () => CampaignService.send(projectId, campaign.id);
  const due = () => prisma.campaign.update({where: {id: campaign.id}, data: {accountBroadcastNextAt: new Date(0)}});
  const configure = (emailAccountId: string, agentId?: string, fallback = 'PAUSE') => CampaignService.configureBroadcast(projectId,
    campaign.id, {version: 1, sender: {mode: 'FIXED', emailAccountId}, content: agentId ? {mode: 'AGENT', agentId, fallback} : {mode: 'STATIC'}});
  const generation = () => prisma.campaignGeneration.findUniqueOrThrow({where: {campaignId: campaign.id}});
  const agent = () => prisma.agent.create({data: {projectId, name: 'Fixture generator', url: 'https://agent.fixture.test',
    timeoutSeconds: 60}});
  const enqueue = vi.spyOn(QueueService, 'requeueScheduledEmail').mockResolvedValue();
  const batch = vi.spyOn(QueueService, 'queueCampaignBatch').mockResolvedValue({} as never);
  const sendMail = vi.fn().mockResolvedValue({accepted: ['fixture'], response: '250 2.0.0 OK: queued as campaign-fixture'});
  vi.spyOn(nodemailer, 'createTransport').mockReturnValue({sendMail, close: vi.fn()} as never);
  return {projectId, user, campaign, addAccount, contact, configure, emails, current, run, send, due, generation, agent, enqueue, batch, sendMail};
}

class CallbackApi extends Server {
  constructor() {
    super();
    this.app.use(express.json({verify: (req, _res, buf) => Object.assign(req, {rawBody: buf})}));
    this.app.use(cookies());
    this.addControllers([new Callbacks(), new Campaigns()]);
    const errorHandler: ErrorRequestHandler = (error, _req, res, _next) => {
      res.status(error instanceof HttpException ? error.code : 500).json({message: error.message});
    };
    this.app.use(errorHandler);
  }

  get application() { return this.app; }
}

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllEnvs();
});

describe('opt-in account broadcasts (PostgreSQL)', () => {
  it.each([undefined, 'false', 'true'])('requires an explicit send, not deployment flags (%s)', async stale => {
    vi.stubEnv('EMAIL_ACCOUNT_SMTP_DISPATCH_ENABLED', stale);
    vi.stubEnv('EMAIL_ACCOUNT_WORKFLOW_DISPATCH_ENABLED', stale);
    vi.stubEnv('EMAIL_ACCOUNT_CAMPAIGN_DISPATCH_ENABLED', stale);
    const f = await seed();
    const account = await f.addAccount('ready');
    await f.contact('lead');
    await f.configure(account.id);
    const preflight = await CampaignService.broadcastStatus(f.projectId, f.campaign.id, true);
    expect(preflight).toMatchObject({ready: true, status: 'DRAFT', recipients: 1});
    expect(preflight).not.toHaveProperty('dispatchEnabled');
    expect(await CampaignService.recoverAccountBroadcasts()).toBe(0);
    expect(await f.emails()).toEqual([]);
    await f.send();
    await f.run();
    await processEmailJob((await f.emails())[0]!.id);
    expect(f.sendMail).toHaveBeenCalledOnce();
    expect((await f.emails())[0]).toMatchObject({status: 'SENT', smtpOutcome: 'ACCEPTED_BY_SMTP'});
  });
+
  it('rotates over available capacity, skips suppression and never rewrites attribution on replay', async () => {
    const f = await seed();
    const a = await f.addAccount('a');
    const b = await f.addAccount('b');
    const paused = await f.addAccount('paused');
    await prisma.emailAccount.update({where: {id: paused.id}, data: {status: 'PAUSED'}});
    const recipients = await Promise.all(['first', 'second', 'third', 'suppressed'].map(f.contact));
    const suppressed = recipients[3]!;
    await prisma.email.create({data: {projectId: f.projectId, contactId: suppressed.id, sourceType: 'TRANSACTIONAL',
      from: a.from, subject: 'Fixture', body: 'Fixture', bouncedAt: new Date()}});
    await CampaignService.configureBroadcast(f.projectId, f.campaign.id, {version: 1,
      sender: {mode: 'ROTATE', emailAccountIds: [a.id, b.id, paused.id]}, content: {mode: 'STATIC'}});
    const preflight = await CampaignService.broadcastStatus(f.projectId, f.campaign.id, true);
    expect(preflight.senders).toEqual(expect.arrayContaining([{emailAccountId: paused.id, remaining: 1, reason: 'EMAIL_ACCOUNT_INELIGIBLE'}]));
    await f.send();
    await Promise.all([f.run(), f.run(), f.run()]);
    const rows = await f.emails();
    expect(rows).toHaveLength(2);
    expect(new Set(rows.map(row => row.emailAccountId))).toEqual(new Set([a.id, b.id]));
    expect(rows.every(row => row.requiresAccountSmtp && row.contactId !== suppressed.id && !row.workflowExecutionId)).toBe(true);
    expect(await f.current()).toMatchObject({accountBroadcastReason: 'EMAIL_ACCOUNT_LIMIT_EXCEEDED', accountBroadcastFanoutDone: false});
    expect(rows.map(row => row.from).sort()).toEqual([a.from, b.from].sort());
    expect(rows.map(row => row.campaignSenderAccountId).sort()).toEqual([a.id, b.id].sort());
    await prisma.emailAccount.delete({where: {id: a.id}});
    expect((await f.emails()).find(row => row.campaignSenderAccountId === a.id)).toMatchObject({emailAccountId: null, from: a.from});
  });

  it('commits one signed shared result before fan-out and recovers both missing queue handoffs', async () => {
    const f = await seed();
    const a = await f.addAccount('jit', 3);
    const agent = await f.agent();
    await Promise.all(['one', 'two'].map(f.contact));
    await f.configure(a.id, agent.id);
    f.batch.mockRejectedValueOnce(new Error('queue offline'));
    f.enqueue.mockRejectedValue(new Error('queue offline'));
    const invoke = vi.spyOn(AgentService, 'postInvocation').mockResolvedValue('ACCEPTED');
    await f.send();
    await Promise.all([CampaignService.recoverAccountBroadcasts(), f.run()]);
    expect(invoke).toHaveBeenCalledTimes(1);
    expect(await f.emails()).toHaveLength(0);
    const generation = await f.generation();
    const token = invoke.mock.calls[0]![1].token;
    expect(generation.tokenHash).not.toBe(token);
    const api = request(new CallbackApi().application);
    const payload = {version: 1, success: true, type: 'completed', eventId: randomUUID(), idempotencyKey: generation.invocationKey,
      data: {subject: 'Shared subject', body: '<p>Shared copy</p><script>bad()</script>', metadata: {campaignId: randomUUID()}}};
    const callback = (data = payload, valid = true) => {
      const raw = JSON.stringify(data);
      const timestamp = String(Math.floor(Date.now() / 1000));
      const signature = createHmac('sha256', token).update(`${timestamp}.${raw}`).digest('hex');
      return api.post('/callbacks/agents').set('Content-Type', 'application/json').set('Authorization', `Bearer ${token}`)
        .set('x-plunk-timestamp', timestamp).set('x-plunk-signature', valid ? signature : '0'.repeat(64)).send(raw);
    };
    expect((await callback(payload, false)).status).toBe(403);
    expect((await callback({...payload, idempotencyKey: randomUUID()})).status).toBe(403);
    expect((await callback({...payload, data: {...payload.data, body: '<script>bad()</script>'}})).status).toBe(403);
    expect(await f.emails()).toHaveLength(0);
    const responses = await Promise.all([callback(), callback()]);
    expect(responses.map(response => response.status)).toEqual([200, 200]);
    expect(responses.filter(response => response.body.duplicate)).toHaveLength(1);
    expect((await callback({...payload, eventId: randomUUID()})).status).toBe(409);
    expect(await f.emails()).toHaveLength(0);
    await CampaignService.recoverAccountBroadcasts();
    expect(await f.emails()).toHaveLength(2);
    expect(await f.emails()).toEqual(expect.arrayContaining([expect.objectContaining({subject: 'Shared subject', body: '<p>Shared copy</p>'})]));
    expect((await f.emails()).every(row => row.body === '<p>Shared copy</p>' && row.subject === 'Shared subject')).toBe(true);
    f.enqueue.mockResolvedValue();
    expect(await requeueOverdueScheduledEmails({graceMs: -1000})).toBeGreaterThanOrEqual(2);
    for (const row of await f.emails()) {
      await processEmailJob(row.id);
      await processEmailJob(row.id);
    }
    expect(f.sendMail).toHaveBeenCalledTimes(2);
    expect(f.sendMail.mock.calls[0]?.[0]).toMatchObject({headers: {'List-Unsubscribe-Post': 'List-Unsubscribe=One-Click'},
      html: expect.stringContaining('>Unsubscribe</a>')});
    await f.due();
    await f.run();
    expect(await f.current()).toMatchObject({status: 'SENT', totalRecipients: 2, sentCount: 2, deliveredCount: 0});
    const status = JSON.stringify(await CampaignService.broadcastStatus(f.projectId, f.campaign.id));
    for (const secret of [token, generation.tokenHash, 'fixture-agent-secret']) expect(status).not.toContain(secret);
  });

  it('serializes timeout and late callback, committing only validated fallback', async () => {
    const f = await seed();
    const a = await f.addAccount('timeout');
    await f.contact('one');
    const agent = await f.agent();
    await f.configure(a.id, agent.id, 'STATIC');
    const invoke = vi.spyOn(AgentService, 'postInvocation').mockResolvedValue('RETRY');
    await f.send();
    await f.run();
    await f.due();
    await f.run();
    expect(invoke.mock.calls.map(([, input]) => [input.idempotencyKey, input.token])).toEqual(Array(2).fill([
      invoke.mock.calls[0]![1].idempotencyKey, invoke.mock.calls[0]![1].token,
    ]));
    await prisma.campaignGeneration.update({where: {campaignId: f.campaign.id}, data: {deadline: new Date(0)}});
    await f.due();
    const key = (await f.generation()).invocationKey;
    const late = AgentService.handleCallback(invoke.mock.calls[0]![1].token, {version: 1, type: 'completed', success: true,
      eventId: randomUUID(), idempotencyKey: key, data: {subject: 'Late', body: '<p>Late</p>'}});
    const [, callbackResult] = await Promise.allSettled([f.run(), late]);
    expect(callbackResult.status).toBe('rejected');
    expect(await f.generation()).toMatchObject({outcome: 'FALLBACK', reason: 'AGENT_TIMED_OUT'});
    await f.run();
    expect(await f.emails()).toMatchObject([{subject: 'Fallback subject', body: '<p>Fallback copy</p>'}]);
  });

  it('cancels pending generation without allowing late callbacks or fan-out', async () => {
    const f = await seed();
    const a = await f.addAccount('cancelled');
    const agent = await f.agent();
    await f.contact('one');
    await f.configure(a.id, agent.id);
    const invoke = vi.spyOn(AgentService, 'postInvocation').mockResolvedValue('ACCEPTED');
    await f.send();
    await f.run();
    const generation = await f.generation();
    expect((await CampaignService.cancel(f.projectId, f.campaign.id, f.user.id)).campaign.status).toBe('CANCELLED');
    await expect(AgentService.handleCallback(invoke.mock.calls[0]![1].token, {version: 1, type: 'completed', success: true,
      eventId: randomUUID(), idempotencyKey: generation.invocationKey, data: {subject: 'Late', body: '<p>Late</p>'}})).rejects.toThrow('CAMPAIGN_GENERATION_TERMINAL');
    await f.run();
    expect(await f.generation()).toMatchObject({outcome: 'CANCELLED'});
    expect(await f.emails()).toHaveLength(0);
  });

  it('retains paused work and denies cancellation, changed sender snapshot and suppression at dispatch', async () => {
    const f = await seed();
    const a = await f.addAccount('guarded', 5);
    const contacts = await Promise.all(['one', 'two', 'three'].map(f.contact));
    await f.configure(a.id);
    await f.send();
    await f.run();
    const rows = await f.emails();
    await CampaignService.controlBroadcast(f.projectId, f.campaign.id, 'pause', f.user.id);
    await processEmailJob(rows[0]!.id);
    expect(await f.emails()).toMatchObject(rows.map((_, i) => i === 0 ? {status: 'SCHEDULED', error: 'CAMPAIGN_PAUSED'} : {status: 'SCHEDULED'}));
    await CampaignService.controlBroadcast(f.projectId, f.campaign.id, 'resume', f.user.id);
    await prisma.contact.update({where: {id: contacts[0]!.id}, data: {subscribed: false}});
    await processEmailJob(rows.find(row => row.contactId === contacts[0]!.id)!.id);
    await prisma.emailAccount.update({where: {id: a.id}, data: {replyTo: 'changed@sender.fixture.test'}});
    await processEmailJob(rows.find(row => row.contactId === contacts[1]!.id)!.id);
    await CampaignService.cancel(f.projectId, f.campaign.id);
    for (const row of rows) await processEmailJob(row.id);
    expect(f.sendMail).not.toHaveBeenCalled();
    expect((await f.emails()).map(row => row.error).sort()).toEqual(['CAMPAIGN_CANCELLED', 'CAMPAIGN_CANCELLED', 'RECIPIENT_INELIGIBLE']);
    expect((await f.emails()).every(row => row.emailAccountId === a.id && row.replyTo === null)).toBe(true);
  });

  it('does not exceed the shared quota when campaign and workflow claims race', async () => {
    const f = await seed();
    const account = await f.addAccount('shared');
    const c = await f.contact('one');
    await f.configure(account.id);
    await f.send();
    await f.run();
    const [broadcast] = await f.emails();
    const workflow = await factories.createWorkflow({projectId: f.projectId, enabled: true});
    const run = await factories.createWorkflowExecution(workflow.id, c.id);
    await prisma.workflowExecution.update({where: {id: run.id}, data: {emailAccountId: account.id}});
    const step = await prisma.workflowStep.create({data: {workflowId: workflow.id, type: 'SEND_EMAIL', name: 'Fixture',
      config: {}, position: {x: 0, y: 0}}});
    const visit = await prisma.workflowStepExecution.create({data: {executionId: run.id, stepId: step.id}});
    const touch = await prisma.email.create({data: {projectId: f.projectId, contactId: c.id, status: 'SCHEDULED',
      from: account.from, subject: 'Workflow fixture', body: 'Fixture', emailAccountId: account.id, sourceType: 'WORKFLOW',
      requiresAccountSmtp: true, workflowExecutionId: run.id, workflowStepExecutionId: visit.id,
      scheduledFor: new Date(0), smtpWindowClosesAt: new Date(Date.now() + 60000)}});
    const claims = await Promise.allSettled([EmailService.claimAccountDispatch(f.projectId, broadcast!.id),
      EmailService.claimAccountDispatch(f.projectId, touch.id)]);
    expect(claims.filter(claim => claim.status === 'fulfilled' && claim.value.claimed)).toHaveLength(1);
    expect(await prisma.email.count({where: {emailAccountId: account.id, status: 'SENDING'}})).toBe(1);
    const loser = await prisma.email.findFirstOrThrow({where: {emailAccountId: account.id, status: 'SCHEDULED'}});
    expect(await EmailService.claimAccountDispatch(f.projectId, loser.id)).toEqual({claimed: false, reason: 'EMAIL_ACCOUNT_LIMIT_EXCEEDED'});
  });

  it('scopes configuration, preflight, and scheduled controls to the authenticated project', async () => {
    const f = await seed();
    const a = await f.addAccount('api');
    await f.contact('one');
    const foreign = await factories.createUserWithProject();
    const ownerKey = `sk_${randomUUID()}`;
    const foreignKey = `sk_${randomUUID()}`;
    await prisma.project.update({where: {id: f.projectId}, data: {secret: ownerKey}});
    await prisma.project.update({where: {id: foreign.project.id}, data: {secret: foreignKey}});
    const api = request(new CallbackApi().application);
    const path = `/campaigns/${f.campaign.id}`;
    const config = {version: 1, sender: {mode: 'FIXED', emailAccountId: a.id}, content: {mode: 'STATIC'}};
    await api.put(`${path}/account-broadcast`).send({config}).expect(401);
    await api.put(`${path}/account-broadcast`).set('Authorization', `Bearer ${foreignKey}`).send({config}).expect(404);
    await api.put(`${path}/account-broadcast`).set('Authorization', `Bearer ${ownerKey}`).send({config}).expect(200);
    const preflight = await api.get(`${path}/account-broadcast/preflight`).set('Authorization', `Bearer ${ownerKey}`).expect(200);
    expect(preflight.body.data).toMatchObject({ready: true, recipients: 1});
    vi.spyOn(QueueService, 'scheduleCampaign').mockResolvedValue({} as never);
    await CampaignService.send(f.projectId, f.campaign.id, new Date(Date.now() + 60_000));
    await f.run();
    expect(await f.emails()).toHaveLength(0);
    await api.post(`${path}/account-broadcast/pause`).set('Authorization', `Bearer ${foreignKey}`).expect(404);
    await api.post(`${path}/account-broadcast/pause`).set('Authorization', `Bearer ${ownerKey}`).expect(200);
    const status = await api.get(`${path}/account-broadcast`).set('Authorization', `Bearer ${ownerKey}`).expect(200);
    expect(status.body.data).toMatchObject({status: 'SCHEDULED', reason: 'CAMPAIGN_PAUSED'});
    await api.post(`${path}/account-broadcast/resume`).set('Authorization', `Bearer ${ownerKey}`).expect(200);
    await api.post(`${path}/cancel`).set('Authorization', `Bearer ${ownerKey}`).expect(200);
    expect(await f.current()).toMatchObject({status: 'CANCELLED', accountBroadcastNextAt: null});
  });

  it('records a correlated campaign reply as activity without stopping a workflow', async () => {
    const f = await seed();
    const a = await f.addAccount('reply');
    const c = await f.contact('receiver');
    const workflow = await factories.createWorkflow({projectId: f.projectId});
    const run = await factories.createWorkflowExecution(workflow.id, c.id);
    await f.configure(a.id);
    await f.send();
    await f.run();
    const [original] = await f.emails();
    await processEmailJob(original!.id);
    const row = await prisma.email.findUniqueOrThrow({where: {id: original!.id}});
    expect(row.smtpOutcome).toBe('ACCEPTED_BY_SMTP');
    await prisma.emailAccount.update({where: {id: a.id}, data: {inboundEnabled: true, imapVerifiedAt: new Date(),
      imapConfig: {folders: ['INBOX']}, imapCredentialCiphertext: 'unused-fixture'}});
    const lease = (await EmailAccountService.acquireImapLease(f.projectId, a.id, 'INBOX'))!;
    const [receiptId] = (await EmailAccountService.recordImapScan({projectId: f.projectId, accountId: a.id, folder: 'INBOX',
      generation: lease.generation, uidValidity: '1', fromUid: 1n, throughUid: 1n, uids: [1n]}))!;
    await EmailAccountService.releaseImapLease(f.projectId, a.id, 'INBOX', lease.generation);
    vi.spyOn(EmailAccountService, 'fetchImapReceipt').mockResolvedValue({state: 'FETCHED', source: Buffer.from([
      `From: ${c.email}`, `To: ${a.from}`, 'Subject: Reply', 'Message-ID: <reply@fixture.test>',
      `In-Reply-To: ${row.rfcMessageId}`, '', 'Synthetic reply', '',
    ].join('\r\n'))});
    expect(await EmailService.processImapReceipt(receiptId!)).toEqual({state: 'PROCESSED', stopped: false});
    expect(await EmailService.processImapReceipt(receiptId!)).toEqual({state: 'ALREADY_HANDLED'});
    expect(await prisma.workflowExecution.findUniqueOrThrow({where: {id: run.id}})).toMatchObject({status: 'RUNNING'});
    expect(await prisma.event.findFirst({where: {projectId: f.projectId, name: 'email.received'}})).toMatchObject({
      data: {originalEmailId: row.id, stopped: false},
    });
  });

  it('rejects cross-project references and cannot route a disabled or uncommitted opt-in row to SES', async () => {
    const f = await seed();
    const a = await f.addAccount('local');
    const c = await f.contact('one');
    const foreign = await factories.createUserWithProject();
    const foreignAgent = await prisma.agent.create({data: {projectId: foreign.project.id, name: 'Foreign', url: 'https://foreign.fixture.test'}});
    await expect(f.configure(a.id, foreignAgent.id)).rejects.toThrow('INVALID_CAMPAIGN_AGENT_REFERENCE');
    const config = {version: 1, sender: {mode: 'FIXED', emailAccountId: a.id}, content: {mode: 'STATIC'}};
    await expect(CampaignService.configureBroadcast(foreign.project.id, f.campaign.id, config)).rejects.toThrow('Campaign not found');
    await expect(f.configure(randomUUID())).rejects.toThrow('INVALID_CAMPAIGN_SENDER_REFERENCE');
    const agent = await f.agent();
    await f.configure(a.id, agent.id);
    await f.send();
    await CampaignService.controlBroadcast(f.projectId, f.campaign.id, 'pause', f.user.id);
    await f.run();
    expect(await f.current()).toMatchObject({accountBroadcastReason: 'CAMPAIGN_PAUSED'});
    const email = await prisma.email.create({data: {projectId: f.projectId, campaignId: f.campaign.id, contactId: c.id,
      sourceType: 'CAMPAIGN', from: a.from, subject: 'Uncommitted', body: 'Uncommitted'}});
    await processEmailJob(email.id);
    expect(await prisma.email.findUnique({where: {id: email.id}})).toMatchObject({status: 'FAILED', sentAt: null, smtpSubmissionStartedAt: null});
    await CampaignService.controlBroadcast(f.projectId, f.campaign.id, 'resume', f.user.id);
    await prisma.campaign.update({where: {id: f.campaign.id}, data: {status: 'SENDING'}});
    await prisma.email.update({where: {id: email.id}, data: {status: 'PENDING', emailAccountId: a.id, campaignSenderAccountId: a.id, requiresAccountSmtp: true}});
    expect(await EmailService.claimAccountDispatch(f.projectId, email.id)).toEqual({claimed: false, reason: 'CAMPAIGN_CONTENT_OR_SENDER_MISMATCH'});
    expect(f.sendMail).not.toHaveBeenCalled();
  });
});
