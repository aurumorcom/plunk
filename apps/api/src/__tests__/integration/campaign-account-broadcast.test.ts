import {Server} from '@overnightjs/core';
import cookies from 'cookie-parser';
import express, {type ErrorRequestHandler} from 'express';
import {createHmac, randomUUID} from 'node:crypto';
import nodemailer from 'nodemailer';
import request from 'supertest';
import {afterEach, describe, expect, it, vi} from 'vitest';

import {factories, getPrismaClient} from '../../../../../test/helpers';
import {API_URI, DASHBOARD_URI} from '../../app/constants.js';
import {AgentCallbacks} from '../../controllers/Agents.js';
import {Campaigns} from '../../controllers/Campaigns.js';
import {Contacts} from '../../controllers/Contacts.js';
import {Unsubscribe} from '../../controllers/Unsubscribe.js';
import {HttpException} from '../../exceptions/index.js';
import {processEmailJob} from '../../jobs/email-processor.js';
import {recoverAccountEmail} from '../../jobs/account-email-recovery-processor.js';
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
  const addAccount = async (name: string, dailyLimit = 1, userId = user.id) => {
    const from = `${name}@${domain.domain}`;
    const account = await prisma.emailAccount.create({data: {projectId, userId, domainId: domain.id,
      from, fromName: name, dailyLimit, inboundEnabled: false}});
    await EmailAccountService.update(projectId, account.id, {smtp: {host, port: 465, security: 'TLS',
      authMethod: 'PASSWORD', username: from}, smtpPassword: 'fixture-only-password'});
    await prisma.emailAccount.update({where: {id: account.id}, data: {status: 'ACTIVE', smtpVerifiedAt: new Date()}});
    await EmailAccountService.authorizeSmtpSender(projectId, account.id, userId);
    return account;
  };
  const contact = (name: string, options: {id?: string; userId?: string} = {}) =>
    prisma.contact.create({data: {projectId, email: `${name}@recipient.fixture.test`, ...options}});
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
  const deferred = () => prisma.campaignDeferredRecipient.findMany({where: {campaignId: campaign.id}, orderBy: {contactId: 'asc'}});
  const retryDue = async () => {
    await prisma.campaignDeferredRecipient.updateMany({where: {campaignId: campaign.id}, data: {retryAt: new Date(0)}});
    await due();
  };
  return {projectId, user, campaign, addAccount, contact, configure, emails, current, run, send, due, generation, agent,
    enqueue, batch, sendMail, deferred, retryDue};
}

class CallbackApi extends Server {
  constructor() {
    super();
    this.app.use(express.json({verify: (req, _res, buf) => Object.assign(req, {rawBody: buf})}));
    this.app.use(cookies());
    this.addControllers([new AgentCallbacks(), new Campaigns(), new Contacts(), new Unsubscribe()]);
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
    expect((await recoverAccountEmail()).queuedCampaigns).toBe(0);
    expect(await f.emails()).toEqual([]);
    await f.send();
    await f.run();
    await processEmailJob((await f.emails())[0]!.id);
    expect(f.sendMail).toHaveBeenCalledOnce();
    expect((await f.emails())[0]).toMatchObject({status: 'SENT', smtpOutcome: 'ACCEPTED_BY_SMTP'});
  });
  it('uses the persisted Email ID for static preference links and attributes the opt-out once', async () => {
    const f = await seed();
    const account = await f.addAccount('ready');
    const contact = await f.contact('preferences');
    const literal = '<a href="https://sender.fixture.test/opt-out">Literal</a>';
    await prisma.contact.update({
      where: {id: contact.id},
      data: {data: {subscribeUrl: 'overridden', unsubscribeUrl: 'overridden', manageUrl: 'overridden'}},
    });
    await prisma.campaign.update({
      where: {id: f.campaign.id},
      data: {
        subject: '{{ manageUrl }}',
        body: `<a href="{{unsubscribeUrl}}">Leave</a><a href="{{subscribeUrl}}">Join</a><a href="{{manageUrl}}">Manage</a>${literal}`,
      },
    });
    await f.configure(account.id);
    await f.send();
    await f.run();
    const [row] = await f.emails();
    const query = `?e=${row!.id}`;
    const path = `/unsubscribe/${contact.id}`;
    const leave = `${DASHBOARD_URI}${path}${query}`;
    const join = `${DASHBOARD_URI}/subscribe/${contact.id}${query}`;
    const manage = `${DASHBOARD_URI}/manage/${contact.id}${query}`;
    const body = `<a href="${leave}">Leave</a><a href="${join}">Join</a><a href="${manage}">Manage</a>${literal}`;
    expect(row).toMatchObject({subject: manage, body});

    await processEmailJob(row!.id);
    expect(f.sendMail).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({
      subject: manage,
      html: `${body}<p><a href="${leave}">Unsubscribe</a></p>`,
      headers: expect.objectContaining({
        'List-Unsubscribe': `<${API_URI}${path}${query}>`,
        'List-Unsubscribe-Post': 'List-Unsubscribe=One-Click',
      }),
    }));

    const api = request(new CallbackApi().application);
    await api.get(`${path}${query}`).expect(302).expect('Location', leave);
    // The dashboard confirmation forwards the query from the rendered body link.
    await api.post(`/contacts/public/${contact.id}/unsubscribe${new URL(leave).search}`).expect(200);
    await api.post(`${path}${query}`).expect(200);
    expect(await prisma.contact.findUniqueOrThrow({where: {id: contact.id}})).toMatchObject({subscribed: false});
    expect(await prisma.event.findMany({where: {projectId: f.projectId, name: 'contact.unsubscribed'}})).toMatchObject([
      {contactId: contact.id, emailId: row!.id},
    ]);
    expect(await f.emails()).toMatchObject([{id: row!.id, status: 'SENT', body, unsubscribedAt: expect.any(Date)}]);
    expect(await f.current()).toMatchObject({unsubscribedCount: 1});
  });

  it('does not retrofit historical queued broadcast HTML', async () => {
    const f = await seed();
    const account = await f.addAccount('ready');
    const contact = await f.contact('historical');
    await f.configure(account.id);
    await f.send();
    await f.run();
    const [row] = await f.emails();
    const leave = `${DASHBOARD_URI}/unsubscribe/${contact.id}`;
    const body = `<a href="${leave}">Historical link</a><p>{{email}}</p>`;
    await prisma.email.update({where: {id: row!.id}, data: {body}});

    await processEmailJob(row!.id);
    expect(f.sendMail).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({
      html: `${body}<p><a href="${leave}?e=${row!.id}">Unsubscribe</a></p>`,
    }));
    expect(await f.emails()).toMatchObject([{id: row!.id, body, status: 'SENT'}]);
  });

  it('rotates over available capacity, skips suppression and never rewrites attribution on replay', async () => {
    const f = await seed();
    const a = await f.addAccount('a');
    const b = await f.addAccount('b');
    const paused = await f.addAccount('paused');
    await prisma.emailAccount.update({where: {id: paused.id}, data: {status: 'PAUSED'}});
    const recipients = await Promise.all(['first', 'second', 'third', 'suppressed'].map(name => f.contact(name)));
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
    expect(await f.current()).toMatchObject({accountBroadcastReason: 'EMAIL_ACCOUNT_LIMIT_EXCEEDED',
      accountBroadcastScanExhausted: true, accountBroadcastFanoutDone: false, accountBroadcastSkipped: 1});
    expect(await f.deferred()).toMatchObject([{reason: 'EMAIL_ACCOUNT_LIMIT_EXCEEDED'}]);
    expect(rows.map(row => row.from).sort()).toEqual([a.from, b.from].sort());
    expect(rows.map(row => row.campaignSenderAccountId).sort()).toEqual([a.id, b.id].sort());
    await prisma.emailAccount.delete({where: {id: a.id}});
    expect((await f.emails()).find(row => row.campaignSenderAccountId === a.id)).toMatchObject({emailAccountId: null, from: a.from});
  });

  it('scans past a paused owner across pages and retries without changing affinity', async () => {
    const f = await seed();
    const blockedSender = await f.addAccount('blocked', 100);
    const teammate = await factories.createUser();
    await prisma.membership.create({data: {projectId: f.projectId, userId: teammate.id, role: 'MEMBER'}});
    const ready = await f.addAccount('ready', 100, teammate.id);
    await prisma.emailAccount.update({where: {id: blockedSender.id}, data: {status: 'PAUSED'}});
    const blocked = await f.contact('blocked', {id: '00-blocked', userId: f.user.id});
    await prisma.contact.createMany({data: Array.from({length: 20}, (_, i) => ({
      projectId: f.projectId, id: `01-ready-${String(i).padStart(2, '0')}`, email: `ready-${i}@recipient.fixture.test`,
    }))});
    await CampaignService.configureBroadcast(f.projectId, f.campaign.id, {version: 1,
      sender: {mode: 'ROTATE', emailAccountIds: [blockedSender.id, ready.id]}, content: {mode: 'STATIC'}});
    await f.send();
    f.batch.mockRejectedValueOnce(new Error('queue offline'));
    await f.run();
    expect(await f.emails()).toHaveLength(19);
    expect(f.batch).toHaveBeenLastCalledWith(expect.objectContaining({campaignId: f.campaign.id}),
      `account-broadcast-${f.campaign.id}-01-ready-18`);
    expect(await f.current()).toMatchObject({accountBroadcastCursor: '01-ready-18', accountBroadcastScanExhausted: false,
      accountBroadcastReason: null});
    await Promise.all([f.run(), f.run()]);
    expect((await f.emails()).map(row => row.emailAccountId)).toEqual(Array(20).fill(ready.id));
    const [row] = await f.deferred();
    expect(row).toMatchObject({contactId: blocked.id, reason: 'EMAIL_ACCOUNT_INELIGIBLE'});
    expect(await f.current()).toMatchObject({accountBroadcastCursor: '01-ready-19', accountBroadcastScanExhausted: true,
      accountBroadcastNextAt: row!.retryAt, accountBroadcastFanoutDone: false});
    expect(f.batch).toHaveBeenCalledTimes(2); // Arm and one fresh-page wake; no deferred-only wake.
    await prisma.emailAccount.update({where: {id: blockedSender.id}, data: {status: 'ACTIVE'}});
    await f.run();
    expect(await f.deferred()).toEqual([row]);
    await f.retryDue();
    await Promise.all([f.run(), f.run()]);
    expect(await f.deferred()).toEqual([]);
    const rows = await f.emails();
    expect(rows).toHaveLength(21);
    expect(rows.find(email => email.contactId === blocked.id)).toMatchObject({emailAccountId: blockedSender.id});
    expect(await f.current()).toMatchObject({accountBroadcastFanoutDone: true, accountBroadcastSkipped: 0, totalRecipients: 21});
  });

  it('allocates a full page to each lane with older work first when capacity is scarce', async () => {
    const f = await seed();
    const account = await f.addAccount('paused', 39);
    await prisma.emailAccount.update({where: {id: account.id}, data: {status: 'PAUSED'}});
    const ids = Array.from({length: 40}, (_, i) => `recipient-${String(i).padStart(2, '0')}`);
    await prisma.contact.createMany({data: ids.map(id => ({projectId: f.projectId, id, email: `${id}@recipient.fixture.test`}))});
    await f.configure(account.id);
    await f.send();
    await f.run();
    expect((await f.deferred()).map(({contactId}) => contactId)).toEqual(ids.slice(0, 20));
    await prisma.emailAccount.update({where: {id: account.id}, data: {status: 'ACTIVE'}});
    await f.retryDue();
    await f.run();
    expect((await f.emails()).map(({contactId}) => contactId)).toEqual(ids.slice(0, 39));
    expect(await f.deferred()).toMatchObject([{contactId: ids[39], reason: 'EMAIL_ACCOUNT_LIMIT_EXCEEDED'}]);
    expect(await f.current()).toMatchObject({accountBroadcastCursor: ids[39], accountBroadcastScanExhausted: false});
    await f.run(); // Short terminal fresh page, without reprocessing the future-due row.
    expect(await f.current()).toMatchObject({accountBroadcastScanExhausted: true, accountBroadcastFanoutDone: false});
    expect(await f.emails()).toHaveLength(39);
  });

  it('rolls back materialization and deferrals if the watermark update fails', async () => {
    const f = await seed();
    const account = await f.addAccount('ready');
    await f.contact('first', {id: 'first'});
    await f.contact('second', {id: 'second'});
    await f.configure(account.id);
    await f.send();
    await prisma.$executeRaw`ALTER TABLE campaigns ADD CONSTRAINT fixture_no_scan CHECK (NOT "accountBroadcastScanExhausted")`;
    try {
      await expect(f.run()).rejects.toThrow('fixture_no_scan');
      expect(await f.current()).toMatchObject({status: 'SCHEDULED', accountBroadcastCursor: null, accountBroadcastSkipped: 0});
      expect(await f.emails()).toEqual([]);
      expect(await f.deferred()).toEqual([]);
      expect(f.enqueue).not.toHaveBeenCalled();
    } finally {
      await prisma.$executeRaw`ALTER TABLE campaigns DROP CONSTRAINT fixture_no_scan`;
    }
    await f.run();
    expect(await f.emails()).toMatchObject([{contactId: 'first'}]);
    expect(await f.deferred()).toMatchObject([{contactId: 'second'}]);
  });

  it('retains retry dates over pause/resume, resolves suppression once, and clears work on cancel', async () => {
    const f = await seed();
    const account = await f.addAccount('paused');
    await prisma.emailAccount.update({where: {id: account.id}, data: {status: 'PAUSED'}});
    const suppressed = await f.contact('suppressed');
    const deleted = await f.contact('deleted');
    await f.contact('remaining');
    await f.configure(account.id);
    await f.send();
    await f.run();
    const backlog = await f.deferred();
    expect(backlog).toHaveLength(3);
    expect(await f.emails()).toHaveLength(0);
    await CampaignService.controlBroadcast(f.projectId, f.campaign.id, 'pause', f.user.id);
    await f.run();
    expect(await f.deferred()).toEqual(backlog);
    await CampaignService.controlBroadcast(f.projectId, f.campaign.id, 'resume', f.user.id);
    await f.run();
    expect(await f.deferred()).toEqual(backlog);
    await prisma.contact.update({where: {id: suppressed.id}, data: {subscribed: false}});
    await prisma.contact.delete({where: {id: deleted.id}});
    expect(await f.deferred()).toHaveLength(2);
    await f.retryDue();
    await Promise.all([f.run(), f.run()]);
    expect(await f.current()).toMatchObject({accountBroadcastSkipped: 1, accountBroadcastFanoutDone: false});
    expect(await f.deferred()).toHaveLength(1);
    await CampaignService.cancel(f.projectId, f.campaign.id);
    await f.run();
    expect(await f.deferred()).toHaveLength(0);
    expect(await f.emails()).toHaveLength(0);
    expect(await f.current()).toMatchObject({status: 'CANCELLED', accountBroadcastReason: 'CAMPAIGN_CANCELLED'});
  });

  it('rechecks the current segment before materializing a deferred contact', async () => {
    const f = await seed();
    const account = await f.addAccount('paused');
    await prisma.emailAccount.update({where: {id: account.id}, data: {status: 'PAUSED'}});
    const contact = await f.contact('segment-member');
    const segment = await prisma.segment.create({data: {projectId: f.projectId, name: 'Fixture segment', type: 'STATIC'}});
    await prisma.segmentMembership.create({data: {segmentId: segment.id, contactId: contact.id}});
    await prisma.campaign.update({where: {id: f.campaign.id}, data: {audienceType: 'SEGMENT', segmentId: segment.id}});
    await f.configure(account.id);
    await f.send();
    await f.run();
    expect(await f.deferred()).toMatchObject([{contactId: contact.id}]);
    await prisma.segmentMembership.update({where: {contactId_segmentId: {contactId: contact.id, segmentId: segment.id}},
      data: {exitedAt: new Date()}});
    await prisma.emailAccount.update({where: {id: account.id}, data: {status: 'ACTIVE'}});
    await f.retryDue();
    await f.run();
    expect(await f.emails()).toHaveLength(0);
    expect(await f.deferred()).toHaveLength(0);
    expect(await f.current()).toMatchObject({accountBroadcastSkipped: 1, accountBroadcastFanoutDone: true, totalRecipients: 0});
  });

  it('resumes an old cursor and completes an old finished fan-out without rescanning', async () => {
    const f = await seed();
    const account = await f.addAccount('ready');
    await f.contact('previous', {id: '01-previous'});
    await f.contact('remaining', {id: '02-remaining'});
    await f.configure(account.id);
    await f.send();
    await prisma.campaign.update({where: {id: f.campaign.id}, data: {accountBroadcastCursor: '01-previous'}});
    await f.run();
    const [row] = await f.emails();
    expect(row).toMatchObject({contactId: '02-remaining'});
    await processEmailJob(row!.id);
    await f.contact('new', {id: '03-new'});
    await prisma.campaign.update({where: {id: f.campaign.id}, data: {accountBroadcastScanExhausted: false}});
    await f.run();
    expect(await f.current()).toMatchObject({status: 'SENT', totalRecipients: 1, sentCount: 1});
    expect(await f.emails()).toHaveLength(1);
  });

  it('blocks durable feedback after claim even if the recipient is subscribed', async () => {
    const f = await seed();
    const account = await f.addAccount('ready');
    const contact = await f.contact('feedback');
    await f.configure(account.id);
    await f.send();
    await f.run();
    const [row] = await f.emails();
    expect(await EmailService.claimAccountDispatch(f.projectId, row!.id)).toMatchObject({claimed: true});
    await prisma.email.create({data: {projectId: f.projectId, contactId: contact.id, sourceType: 'TRANSACTIONAL',
      from: account.from, subject: 'Fixture', body: 'Fixture', complainedAt: new Date()}});
    expect(await EmailService.eligibleAccountContactIds(prisma, f.projectId, [contact.id])).toEqual(new Set());
    expect(await EmailAccountService.submitClaimedEmail(f.projectId, row!.id)).toMatchObject({state: 'BLOCKED'});
    expect(f.sendMail).not.toHaveBeenCalled();
    expect((await f.emails())[0]).toMatchObject({smtpSubmissionStartedAt: null});
  });

  it('uses all local accounts on the domain for grouped health and honors exact thresholds', async () => {
    const f = await seed();
    const candidate = await f.addAccount('candidate');
    const outsideRotation = await f.addAccount('outside-rotation');
    const contact = await f.contact('health');
    const now = new Date();
    const cutoff = new Date(+now - 24 * 60 * 60 * 1000);
    const row = {projectId: f.projectId, contactId: contact.id, sourceType: 'TRANSACTIONAL' as const, from: outsideRotation.from,
      subject: 'Fixture', body: 'Fixture', emailAccountId: outsideRotation.id, requiresAccountSmtp: true,
      smtpSubmissionStartedAt: cutoff};
    const health = () => EmailService.accountSubmissionHealth(prisma, f.projectId, [candidate], now);
    await prisma.email.createMany({data: [
      ...Array.from({length: 15}, () => ({...row, smtpOutcome: 'ACCEPTED_BY_SMTP'})),
      ...['PERMANENT_REJECTION', 'AMBIGUOUS', 'CLOSED_UNKNOWN', 'PERMANENT_REJECTION'].map(smtpOutcome => ({...row, smtpOutcome})),
      {...row, smtpOutcome: 'PERMANENT_REJECTION', smtpSubmissionStartedAt: new Date(+cutoff - 1)},
      {...row, smtpOutcome: 'SUBMISSION_STARTED'},
      {...row, smtpOutcome: 'PERMANENT_REJECTION', requiresAccountSmtp: false},
    ]});
    expect(await health()).toEqual(new Set()); // 4/19: minimum not met.
    await prisma.email.create({data: {...row, smtpOutcome: 'ACCEPTED_BY_SMTP'}});
    expect(await health()).toEqual(new Set([candidate.id])); // 4/20: cutoff is inclusive.
    await prisma.email.create({data: {...row, smtpOutcome: 'ACCEPTED_BY_SMTP'}});
    expect(await health()).toEqual(new Set()); // 4/21: below threshold.
  });

  it('commits one signed shared result before fan-out and recovers both missing queue handoffs', async () => {
    const f = await seed();
    const a = await f.addAccount('jit', 3);
    const agent = await f.agent();
    await Promise.all(['one', 'two'].map(name => f.contact(name)));
    await f.configure(a.id, agent.id);
    f.batch.mockRejectedValueOnce(new Error('queue offline'));
    f.enqueue.mockRejectedValue(new Error('queue offline'));
    const invoke = vi.spyOn(AgentService, 'postInvocation').mockResolvedValue('ACCEPTED');
    await f.send();
    expect((await recoverAccountEmail()).queuedCampaigns).toBe(1);
    expect(invoke).not.toHaveBeenCalled();
    await Promise.all([f.run(), f.run()]);
    expect(invoke).toHaveBeenCalledTimes(1);
    expect(await f.emails()).toHaveLength(0);
    const generation = await f.generation();
    const token = invoke.mock.calls[0]![1].token;
    expect(generation.tokenHash).not.toBe(token);
    const api = request(new CallbackApi().application);
    const copy = {subject: 'Shared {{email}}', body: '<p>{{unsubscribeUrl}}</p>'};
    const payload = {version: 1, success: true, type: 'completed', eventId: randomUUID(), idempotencyKey: generation.invocationKey,
      data: {...copy, body: `${copy.body}<script>bad()</script>`, metadata: {campaignId: randomUUID()}}};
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
    expect((await recoverAccountEmail()).queuedCampaigns).toBe(1);
    expect(await f.emails()).toHaveLength(0);
    await f.run();
    expect(await f.generation()).toMatchObject(copy);
    expect(await f.emails()).toMatchObject([copy, copy]);
    f.enqueue.mockResolvedValue();
    expect(await requeueOverdueScheduledEmails({scope: 'account', graceMs: -1000})).toBeGreaterThanOrEqual(2);
    for (const row of await f.emails()) {
      await processEmailJob(row.id);
      await processEmailJob(row.id);
    }
    expect(f.sendMail).toHaveBeenCalledTimes(2);
    for (const [index, row] of (await f.emails()).entries()) {
      expect(row).toMatchObject(copy);
      expect(f.sendMail.mock.calls[index]?.[0]).toMatchObject({
        subject: copy.subject,
        html: `${copy.body}<p><a href="${DASHBOARD_URI}/unsubscribe/${row.contactId}?e=${row.id}">Unsubscribe</a></p>`,
      });
    }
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
    const snapshot = {subject: f.campaign.subject, body: f.campaign.body};
    expect(await f.generation()).toMatchObject({outcome: 'FALLBACK', reason: 'AGENT_TIMED_OUT', ...snapshot});
    await f.run();
    const [row] = await f.emails();
    expect(row).toMatchObject(snapshot);
    await processEmailJob(row!.id);
    expect(f.sendMail).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({
      subject: snapshot.subject,
      html: `${snapshot.body}<p><a href="${DASHBOARD_URI}/unsubscribe/${row!.contactId}?e=${row!.id}">Unsubscribe</a></p>`,
    }));
    expect(await f.emails()).toMatchObject([{...snapshot, status: 'SENT'}]);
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
    const contacts = await Promise.all(['one', 'two', 'three'].map(name => f.contact(name)));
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
