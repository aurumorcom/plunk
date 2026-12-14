import {Server} from '@overnightjs/core';
import cookies from 'cookie-parser';
import type {ErrorRequestHandler} from 'express';
import {createHmac, randomUUID} from 'node:crypto';
import {readFileSync} from 'node:fs';
import {QueueEvents} from 'bullmq';
import express from 'express';
import {Response} from 'undici';
import nodemailer from 'nodemailer';
import request from 'supertest';
import {afterEach, describe, expect, it, vi} from 'vitest';

import {factories, getPrismaClient} from '../../../../../test/helpers';
import {AgentCallbacks} from '../../controllers/Agents.js';
import {Workflows} from '../../controllers/Workflows.js';
import {HttpException} from '../../exceptions/index.js';
import {createAccountEmailRecoveryWorker} from '../../jobs/account-email-recovery-processor.js';
import {createCampaignWorker} from '../../jobs/campaign-processor.js';
import {createEmailWorker, processEmailJob} from '../../jobs/email-processor.js';
import {createScheduledEmailSweepWorker} from '../../jobs/scheduled-email-sweep-processor.js';
import {createWorkflowWorker} from '../../jobs/workflow-processor-queue.js';
import {AgentService, type AgentCallback} from '../../services/AgentService.js';
import {EmailAccountService} from '../../services/EmailAccountService.js';
import {EmailService} from '../../services/EmailService.js';
import {CampaignService} from '../../services/CampaignService.js';
import {sendRawEmail} from '../../services/SESService.js';
import {accountEmailRecoveryQueue, campaignQueue, emailQueue, QueueService, scheduledEmailSweepQueue, workflowQueue} from '../../services/QueueService.js';
import {coldSendWindow, WorkflowExecutionService} from '../../services/WorkflowExecutionService.js';
import {WorkflowService} from '../../services/WorkflowService.js';

vi.mock('../../app/constants.js', async importOriginal => ({
  ...await importOriginal<typeof import('../../app/constants.js')>(), AGENTS_ENABLED: true, EMAIL_ACCOUNT_ENCRYPTION_KEY: 'ab'.repeat(32),
}));

vi.mock('../../services/SESService.js', () => ({
  sendRawEmail: vi.fn(async () => ({messageId: 'ses-upgrade-fixture'})),
  getSendingQuota: vi.fn(async () => null),
}));

const prisma = getPrismaClient();
async function processDueWorkflowSteps() {
  const runs = await prisma.workflowExecution.findMany({
    where: {coldPausedAt: null, coldNextActionAt: {lte: new Date()}, status: {in: ['RUNNING', 'WAITING']}},
    orderBy: [{coldNextActionAt: 'asc'}, {id: 'asc'}],
    select: {id: true, currentStepId: true},
  });
  let processed = 0;
  for (const run of runs) {
    if (!run.currentStepId) continue;
    await WorkflowExecutionService.processStepExecution(run.id, run.currentStepId);
    processed++;
  }
  return processed;
}

const host = 'smtp.fixture.test';
const start = new Date('2027-03-12T22:05:00Z'); // Friday, after New York's window, before spring DST.
const firstDue = new Date('2027-03-15T13:00:00Z');
const nextDue = new Date('2027-03-15T14:00:00Z');
const delivery = {mode: 'COLD', timezoneKey: 'timezone', fallbackTimezone: 'UTC', weekdays: [1, 2, 3, 4, 5],
  startMinute: 540, endMinute: 1020, thread: 'REPLY', stopOnHumanReply: true, minimumGapMinutes: 0} as const;

async function seed(useEnrollment = false) {
  vi.setSystemTime(start);
  vi.stubEnv('EMAIL_ACCOUNT_ALLOWED_MAIL_HOSTS', host);
  const {project, user} = await factories.createUserWithProject();
  const projectId = project.id;
  const domain = await factories.createDomain({projectId, domain: 'sender.fixture.test'});
  const addAccount = async (name: string) => {
    const from = `${name}@${domain.domain}`;
    const account = await prisma.emailAccount.create({data: {projectId, userId: user.id, domainId: domain.id,
      from, fromName: 'Fixture Sender', inboundEnabled: true, imapVerifiedAt: new Date(),
      imapConfig: {folders: ['INBOX']}, imapCredentialCiphertext: 'unused-fixture'}});
    await EmailAccountService.update(projectId, account.id, {smtp: {host, port: 465, security: 'TLS',
      authMethod: 'PASSWORD', username: from}, smtpPassword: 'fixture-only-password'});
    await prisma.emailAccount.update({where: {id: account.id}, data: {status: 'ACTIVE', smtpVerifiedAt: new Date(), imapVerifiedAt: new Date()}});
    await EmailAccountService.authorizeSmtpSender(projectId, account.id, user.id);
    return account;
  };
  const account = await addAccount('first');
  const contact = await prisma.contact.create({data: {projectId, email: 'lead@recipient.fixture.test', userId: user.id,
    subscribed: true, data: {name: 'Taylor', timezone: 'America/New_York'}}});
  const workflow = await factories.createWorkflow({projectId, enabled: true});
  const template = await prisma.template.create({data: {projectId, name: 'Cold fixture', type: 'COLD',
    subject: 'Hello {{ name }}', body: '<p>Hello {{ name }}</p>', from: 'unused@sender.fixture.test'}});
  const config = {version: 1, content: {mode: 'TEMPLATE', templateId: template.id},
    sender: {mode: 'FIXED', emailAccountId: account.id}, delivery: {...delivery, weekdays: [...delivery.weekdays]}};
  const touch = () => WorkflowService.addStep(projectId, workflow.id, {type: 'SEND_EMAIL', name: 'Touch', config,
    position: {x: 0, y: 0}});
  const first = await touch();
  await WorkflowService.addStep(projectId, workflow.id, {type: 'DELAY', name: 'Pace', config: {amount: 1, unit: 'hours'},
    position: {x: 0, y: 0}});
  const second = await touch();
  const enqueue = vi.spyOn(QueueService, 'queueColdWorkflowEmail').mockResolvedValue();
  const run = await (async () => {
    if (!useEnrollment) {
      return prisma.workflowExecution.create({data: {workflowId: workflow.id, currentStepId: first.id, contactId: contact.id}});
    }
    const trigger = await prisma.workflowStep.findFirstOrThrow({where: {workflowId: workflow.id, type: 'TRIGGER'}});
    await prisma.workflowTransition.create({data: {fromStepId: trigger.id, toStepId: first.id}});
    expect(await prisma.workflowExecution.count({where: {workflowId: workflow.id}})).toBe(0);
    expect(await prisma.email.count({where: {projectId}})).toBe(0);
    return WorkflowService.startExecution(projectId, workflow.id, contact.id);
  })();
  const loadRun = () => prisma.workflowExecution.findUniqueOrThrow({where: {id: run.id}});
  const emails = () => prisma.email.findMany({where: {workflowExecutionId: run.id, sourceType: 'WORKFLOW'}, orderBy: {scheduledFor: 'asc'}});
  const sendMail = vi.fn().mockResolvedValue({accepted: [contact.email], response: '250 2.0.0 OK: queued as cadence-fixture'});
  vi.spyOn(nodemailer, 'createTransport').mockReturnValue({sendMail, close: vi.fn()} as never);
  return {project, projectId, user, addAccount, account, contact, workflow, template, config, first, second, run, loadRun, emails, enqueue, sendMail};
}

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllEnvs();
});

describe('account dispatch upgrade', () => {
  it('requires durable holds before consumers start and keeps them across a worker restart', async () => {
    const f = await seed();
    // Build the persisted shape that the old workers could leave behind: one
    // staged touch without a reason, and one runnable continuation never handed to Redis.
    await WorkflowExecutionService.processStepExecution(f.run.id, f.first.id);
    const [staged] = await f.emails();
    const continuation = await prisma.workflowExecution.create({data: {workflowId: f.workflow.id, contactId: f.contact.id,
      currentStepId: f.first.id, status: 'WAITING', coldNextActionAt: firstDue}});
    await prisma.workflowExecution.update({where: {id: f.run.id}, data: {coldDeferReason: null, coldNextActionAt: firstDue}});
    const campaign = await prisma.campaign.create({data: {projectId: f.projectId, name: 'Upgrade fixture',
      from: f.account.from, subject: 'Upgrade fixture', body: '<p>Fixture</p>'}});
    await CampaignService.configureBroadcast(f.projectId, campaign.id, {version: 1,
      sender: {mode: 'FIXED', emailAccountId: f.account.id}, content: {mode: 'STATIC'}});
    await CampaignService.send(f.projectId, campaign.id);
    await CampaignService.advanceBroadcast(f.projectId, campaign.id);
    const broadcast = await prisma.email.findFirstOrThrow({where: {campaignId: campaign.id}});
    const waitingCampaign = await prisma.campaign.create({data: {projectId: f.projectId, name: 'Never handed off',
      from: f.account.from, subject: 'Upgrade fixture', body: '<p>Fixture</p>'}});
    await CampaignService.configureBroadcast(f.projectId, waitingCampaign.id, {version: 1,
      sender: {mode: 'FIXED', emailAccountId: f.account.id}, content: {mode: 'STATIC'}});
    await CampaignService.send(f.projectId, waitingCampaign.id);
    await (await campaignQueue.getJob(`campaign-${waitingCampaign.id}-batch-1`))!.remove();
    await prisma.campaign.update({where: {id: waitingCampaign.id}, data: {accountBroadcastReason: 'ACCOUNT_BROADCAST_DISPATCH_DISABLED'}});
    await (await emailQueue.getJob(`account-broadcast-email-${broadcast.id}`))!.remove();
    const priorTouch = await emailQueue.add('send-email', {emailId: staged!.id}, {delay: 60_000});
    await prisma.email.update({where: {id: broadcast.id}, data: {error: null, scheduledFor: firstDue}});
    const inert = {projectId: f.projectId, contactId: f.contact.id, campaignId: campaign.id,
      sourceType: 'CAMPAIGN' as const, from: f.account.from, subject: 'Not for replay', body: 'Fixture',
      requiresAccountSmtp: true, emailAccountId: f.account.id};
    const cancelled = await prisma.email.create({data: {...inert, status: 'CANCELLED'}});
    const ambiguous = await prisma.email.create({data: {...inert, status: 'SENDING', smtpOutcome: 'AMBIGUOUS',
      smtpSubmissionStartedAt: start, smtpAttemptCount: 1}});
    const legacy = await prisma.email.create({data: {...inert, campaignId: null, sourceType: 'WORKFLOW',
      requiresAccountSmtp: false, emailAccountId: null}});

    const sql = readFileSync(new URL('../../../../../docs/operations/account-dispatch-cutover.sql', import.meta.url), 'utf8');
    type Entry = {id: string; reason: string | null; containment: string};
    const inventory = () => prisma.$queryRawUnsafe<Entry[]>(sql);
    const noGo = async () => (await inventory()).filter(row => row.containment === 'BLOCKED').map(row => row.id);
    expect(await priorTouch.getState()).toBe('delayed');
    expect(await emailQueue.getJob(`account-broadcast-email-${broadcast.id}`)).toBeUndefined();
    expect(await inventory()).toEqual(expect.arrayContaining([expect.objectContaining({id: staged!.id, reason: null}),
      expect.objectContaining({id: broadcast.id, reason: null})]));
    expect(await noGo()).toEqual(expect.arrayContaining([f.run.id, continuation.id, campaign.id, waitingCampaign.id, staged!.id, broadcast.id]));
    await WorkflowService.setPaused(f.projectId, f.workflow.id, f.run.id, true, f.user.id);
    await CampaignService.controlBroadcast(f.projectId, campaign.id, 'pause', f.user.id);
    await CampaignService.controlBroadcast(f.projectId, waitingCampaign.id, 'pause', f.user.id);
    expect(await noGo()).toEqual([continuation.id]);
    await WorkflowService.setPaused(f.projectId, f.workflow.id, continuation.id, true, f.user.id);
    expect(await noGo()).toEqual([]);

    vi.setSystemTime(new Date(+firstDue + 180_000));
    const events = [emailQueue, campaignQueue, scheduledEmailSweepQueue, workflowQueue, accountEmailRecoveryQueue].map(queue =>
      new QueueEvents(queue.name, {connection: queue.opts.connection}));
    try {
      await Promise.all(events.map(event => event.waitUntilReady()));
      for (const restart of [false, true]) {
        const workers = [await createEmailWorker(), createCampaignWorker(), createScheduledEmailSweepWorker(), createWorkflowWorker(), createAccountEmailRecoveryWorker()];
        try {
          const emailJob = restart ? await emailQueue.add('send-email', {emailId: staged!.id}) : priorTouch;
          if (!restart) await priorTouch.promote();
          const campaignJob = await QueueService.queueCampaignBatch({campaignId: campaign.id, batchNumber: 1, offset: 0, limit: 100},
            `upgrade-check-${restart}`);
          const workflowJob = await QueueService.queueWorkflowStep(continuation.id, f.first.id, 0, `upgrade-step-${restart}`);
          const sweep = await scheduledEmailSweepQueue.add('sweep', {});
          expect(await sweep.waitUntilFinished(events[2]!, 5_000)).toEqual({requeued: 0});
          const recovery = await accountEmailRecoveryQueue.add('recover', {});
          expect(await recovery.waitUntilFinished(events[4]!, 5_000)).toMatchObject({requeuedScheduled: 0});
          await Promise.all([emailJob.waitUntilFinished(events[0]!, 5_000), campaignJob.waitUntilFinished(events[1]!, 5_000),
            workflowJob.waitUntilFinished(events[3]!, 5_000)]);
          expect(await prisma.campaign.findUniqueOrThrow({where: {id: waitingCampaign.id}})).toMatchObject({
            status: 'SCHEDULED', accountBroadcastFanoutDone: false, accountBroadcastCursor: null});
          expect(await prisma.email.count({where: {campaignId: waitingCampaign.id}})).toBe(0);
          expect(await prisma.email.count({where: {workflowExecutionId: continuation.id}})).toBe(0);
          expect(await prisma.email.findUniqueOrThrow({where: {id: staged!.id}})).toMatchObject({smtpSubmissionStartedAt: null, smtpAttemptCount: 0});
          expect(await prisma.email.findUniqueOrThrow({where: {id: broadcast.id}})).toMatchObject({smtpSubmissionStartedAt: null, smtpAttemptCount: 0});
          expect(f.sendMail).not.toHaveBeenCalled();
          expect(sendRawEmail).not.toHaveBeenCalled();
        } finally {
          await Promise.all(workers.map(worker => worker.close()));
        }
      }
    } finally {
      await Promise.all(events.map(event => event.close()));
    }
    await WorkflowService.setPaused(f.projectId, f.workflow.id, f.run.id, false, f.user.id);
    expect(await processDueWorkflowSteps()).toBe(1);
    for (const id of [staged!.id, broadcast.id, cancelled.id, ambiguous.id, legacy.id]) await processEmailJob(id);
    expect(f.sendMail).toHaveBeenCalledOnce();
    expect(sendRawEmail).toHaveBeenCalledOnce();
    expect(await f.emails()).toEqual([expect.objectContaining({status: 'SENT', smtpAttemptCount: 1})]);
    expect(await prisma.email.findUniqueOrThrow({where: {id: cancelled.id}})).toMatchObject({status: 'CANCELLED'});
    expect(await prisma.email.findUniqueOrThrow({where: {id: ambiguous.id}})).toMatchObject({status: 'SENDING',
      smtpOutcome: 'AMBIGUOUS', smtpSubmissionStartedAt: start, smtpAttemptCount: 1});
    expect(await prisma.email.findUniqueOrThrow({where: {id: legacy.id}})).toMatchObject({status: 'SENT', emailAccountId: null});
  });
});

describe('template-backed cold cadence', () => {
  it.each([undefined, 'false', 'true'])('requires an explicit start, not deployment flags (%s)', async stale => {
    vi.stubEnv('EMAIL_ACCOUNT_WORKFLOW_DISPATCH_ENABLED', stale);
    vi.stubEnv('EMAIL_ACCOUNT_SMTP_DISPATCH_ENABLED', stale);
    vi.stubEnv('EMAIL_ACCOUNT_CAMPAIGN_DISPATCH_ENABLED', stale);
    const {enqueue, emails, sendMail} = await seed(true);
    await vi.waitFor(() => expect(enqueue).toHaveBeenCalledOnce());
    vi.setSystemTime(firstDue);
    await processEmailJob((await emails())[0]!.id);
    expect(sendMail).toHaveBeenCalledOnce();
    expect((await emails())[0]).toMatchObject({status: 'SENT', smtpOutcome: 'ACCEPTED_BY_SMTP'});
  });

  it.each(['thread', 'reply', 'cancel'])('recovers a persisted two-touch run: %s', async scenario => {
    const {projectId, user, account, contact, workflow, first, second, run, loadRun, emails, enqueue, sendMail} = await seed();
    enqueue.mockRejectedValueOnce(new Error('simulated lost queue handoff'));
    await WorkflowExecutionService.processStepExecution(run.id, first.id);
    const [initial] = await emails();
    expect(initial).toMatchObject({status: 'SCHEDULED', emailAccountId: account.id, from: account.from,
      subject: 'Hello Taylor', scheduledFor: firstDue, smtpWindowClosesAt: new Date('2027-03-15T21:00:00Z')});
    expect(await loadRun()).toMatchObject({status: 'WAITING', coldNextActionAt: firstDue, coldSenderBound: true});
    expect(await processDueWorkflowSteps()).toBe(0);
    vi.setSystemTime(firstDue);
    expect(await processDueWorkflowSteps()).toBe(1);
    expect(enqueue).toHaveBeenLastCalledWith(initial!.id, firstDue);
    await processEmailJob(initial!.id);
    await processEmailJob(initial!.id);
    const [accepted] = await emails();
    expect(accepted).toMatchObject({status: 'SENT', smtpOutcome: 'ACCEPTED_BY_SMTP', deliveredAt: null});
    expect(sendMail).toHaveBeenCalledOnce();
    vi.setSystemTime(new Date('2027-03-15T13:05:00Z'));
    expect(await processDueWorkflowSteps()).toBe(1);
    expect(await loadRun()).toMatchObject({currentStepId: second.id, coldDeferReason: 'CADENCE_DELAY',
      coldNextActionAt: new Date('2027-03-15T14:05:00Z')});
    vi.setSystemTime(new Date(nextDue.getTime() + 5 * 60_000));
    await Promise.all([processDueWorkflowSteps(), WorkflowExecutionService.processStepExecution(run.id, second.id)]);
    const outbox = await emails();
    expect(outbox).toHaveLength(2);
    const follow = outbox[1]!;
    expect(follow).toMatchObject({status: 'SCHEDULED', emailAccountId: account.id});
    if (scenario === 'reply') {
      const otherRun = await prisma.workflowExecution.create({data: {workflowId: workflow.id, contactId: contact.id}});
      const lease = (await EmailAccountService.acquireImapLease(projectId, account.id, 'INBOX'))!;
      const [receiptId] = (await EmailAccountService.recordImapScan({projectId, accountId: account.id, folder: 'INBOX',
        generation: lease.generation, uidValidity: '1', fromUid: 1n, throughUid: 1n, uids: [1n]}))!;
      await EmailAccountService.releaseImapLease(projectId, account.id, 'INBOX', lease.generation);
      const source = Buffer.from([`From: ${contact.email}`, `To: ${account.from}`, 'Subject: Re: Hello Taylor',
        'Message-ID: <reply@recipient.fixture.test>', `In-Reply-To: ${accepted!.rfcMessageId}`, '', 'Human reply', ''].join('\r\n'));
      vi.spyOn(EmailAccountService, 'fetchImapReceipt').mockResolvedValue({state: 'FETCHED', source});
      expect(await EmailService.processImapReceipt(receiptId!)).toEqual({state: 'PROCESSED', stopped: true});
      expect(await prisma.workflowExecution.findUnique({where: {id: otherRun.id}})).toMatchObject({status: 'RUNNING'});
    } else if (scenario === 'cancel') {
      await expect(WorkflowService.cancelExecution('foreign', workflow.id, run.id)).rejects.toThrow('not found');
      await WorkflowService.cancelExecution(projectId, workflow.id, run.id, user.id);
    }
    await processEmailJob(follow.id);
    await processEmailJob(follow.id);
    vi.setSystemTime(new Date('2027-03-15T14:10:00Z'));
    await processDueWorkflowSteps();
    if (scenario === 'thread') {
      expect(sendMail).toHaveBeenCalledTimes(2);
      expect(sendMail).toHaveBeenLastCalledWith(expect.objectContaining({envelope: {from: account.from, to: [contact.email]},
        inReplyTo: accepted!.rfcMessageId, references: [accepted!.rfcMessageId]}));
      expect(await loadRun()).toMatchObject({status: 'COMPLETED', coldNextActionAt: null});
    } else {
      expect(sendMail).toHaveBeenCalledOnce();
      expect(await loadRun()).toMatchObject({status: 'CANCELLED', exitReason: scenario === 'reply' ? 'HUMAN_REPLY' : 'Cancelled by user'});
      expect(await prisma.email.findUnique({where: {id: follow.id}})).toMatchObject({status: 'CANCELLED', smtpAttemptCount: 0});
    }
    expect(await prisma.contact.findUnique({where: {id: contact.id}})).toMatchObject({userId: user.id, subscribed: true});
  });

  it('keeps a rotating sender sticky through both account and manual run pauses', async () => {
    const {projectId, user, addAccount, account, workflow, first, run, loadRun, emails, config, sendMail} = await seed();
    const alternate = await addAccount('alternate');
    await prisma.workflowStep.update({where: {id: first.id}, data: {config: {...config, sender: {mode: 'ROTATE', emailAccountIds: [account.id, alternate.id]}}}});
    await WorkflowExecutionService.processStepExecution(run.id, first.id);
    const [email] = await emails();
    const chosen = email!.emailAccountId!;
    await prisma.emailAccount.update({where: {id: chosen}, data: {status: 'PAUSED'}});
    vi.setSystemTime(firstDue);
    await processEmailJob(email!.id);
    await processDueWorkflowSteps();
    expect(await loadRun()).toMatchObject({emailAccountId: chosen, coldDeferReason: 'STICKY_SENDER_UNAVAILABLE'});
    expect(sendMail).not.toHaveBeenCalled();
    await expect(WorkflowService.setPaused('foreign', workflow.id, run.id, true, null)).rejects.toThrow('not found');
    await WorkflowService.setPaused(projectId, workflow.id, run.id, true, user.id);
    await prisma.emailAccount.update({where: {id: chosen}, data: {status: 'ACTIVE'}});
    await processEmailJob(email!.id);
    expect(await processDueWorkflowSteps()).toBe(0);
    expect(sendMail).not.toHaveBeenCalled();
    await WorkflowService.setPaused(projectId, workflow.id, run.id, false, user.id);
    await processDueWorkflowSteps();
    await processEmailJob(email!.id);
    expect(await loadRun()).toMatchObject({emailAccountId: chosen, coldPausedAt: null});
    expect(sendMail).toHaveBeenCalledOnce();
    expect(await emails()).toHaveLength(1);
  });

  it('rejects foreign references at save and fails closed on foreign persisted config', async () => {
    const {projectId, workflow, first, run, loadRun, emails, config} = await seed();
    const {project: other, user: otherUser} = await factories.createUserWithProject();
    const domain = await factories.createDomain({projectId: other.id, domain: 'other.fixture.test'});
    const foreignAccount = await prisma.emailAccount.create({data: {projectId: other.id, userId: otherUser.id,
      domainId: domain.id, from: 'other@other.fixture.test'}});
    const foreignSender = {...config, sender: {...config.sender, emailAccountId: foreignAccount.id}};
    const foreign = await prisma.template.create({data: {projectId: other.id, name: 'Other', type: 'COLD', subject: 'Other',
      body: '<p>Other</p>', from: 'other@sender.fixture.test'}});
    const invalid = {...config, content: {...config.content, templateId: foreign.id}};
    await expect(WorkflowService.addStep(projectId, workflow.id, {type: 'SEND_EMAIL', name: 'Invalid', config: invalid,
      position: {x: 0, y: 0}})).rejects.toThrow('INVALID_COLD_TEMPLATE');
    await expect(WorkflowService.addStep(projectId, workflow.id, {type: 'SEND_EMAIL', name: 'Invalid',
      config: {...config, version: 2}, position: {x: 0, y: 0}})).rejects.toThrow('INVALID_COLD_WORKFLOW_CONFIG');
    await expect(WorkflowService.addStep(projectId, workflow.id, {type: 'SEND_EMAIL', name: 'Invalid',
      config: foreignSender, position: {x: 0, y: 0}})).rejects.toThrow('INVALID_COLD_SENDER_REFERENCE');
    await prisma.workflowStep.update({where: {id: first.id}, data: {config: invalid}});
    await WorkflowExecutionService.processStepExecution(run.id, first.id);
    expect(await loadRun()).toMatchObject({status: 'FAILED', exitReason: 'INVALID_COLD_TEMPLATE'});
    expect(await emails()).toEqual([]);
    const otherRun = await prisma.workflowExecution.create({data: {workflowId: workflow.id, currentStepId: first.id,
      contactId: (await loadRun()).contactId}});
    await prisma.workflowStep.update({where: {id: first.id}, data: {config: foreignSender}});
    await WorkflowExecutionService.processStepExecution(otherRun.id, first.id);
    expect(await prisma.workflowExecution.findUniqueOrThrow({where: {id: otherRun.id}})).toMatchObject({
      status: 'FAILED', exitReason: 'INVALID_COLD_SENDER_REFERENCE',
    });
  });

  it('authenticates and project-scopes HTTP run controls', async () => {
    const {project, workflow, first, run} = await seed();
    const {project: other} = await factories.createUserWithProject();
    const ownerKey = `sk_${randomUUID()}`;
    const foreignKey = `sk_${randomUUID()}`;
    await prisma.project.update({where: {id: project.id}, data: {secret: ownerKey}});
    await prisma.project.update({where: {id: other.id}, data: {secret: foreignKey}});
    await WorkflowExecutionService.processStepExecution(run.id, first.id);
    class WorkflowApi extends Server {
      constructor() {
        super();
        this.app.use(cookies());
        this.addControllers(new Workflows());
        const errors: ErrorRequestHandler = (error, _req, res, _next) => {
          res.status(error instanceof HttpException ? error.code : 500).json({error: error.message});
        };
        this.app.use(errors);
      }
      get application() { return this.app; }
    }
    const api = request(new WorkflowApi().application);
    const route = `/workflows/${workflow.id}/executions/${run.id}`;
    await api.post(`${route}/pause`).expect(401);
    await api.post(`${route}/pause`).set('Authorization', `Bearer ${foreignKey}`).expect(404);
    const paused = await api.post(`${route}/pause`).set('Authorization', `Bearer ${ownerKey}`).expect(200);
    expect(paused.body.coldPausedAt).toEqual(expect.any(String));
    const resumed = await api.post(`${route}/resume`).set('Authorization', `Bearer ${ownerKey}`).expect(200);
    expect(resumed.body.coldPausedAt).toBeNull();
    await api.delete(route).set('Authorization', `Bearer ${ownerKey}`).expect(200);
    await api.post(`${route}/resume`).set('Authorization', `Bearer ${ownerKey}`).expect(409);
  });

  it('uses the configured fallback for invalid contact timezones and skips nonexistent local minutes', () => {
    expect(coldSendWindow({...delivery, weekdays: [1]}, {timezone: 'Invalid/Zone'}, start)).toEqual({
      scheduledFor: new Date('2027-03-15T09:00:00Z'), smtpWindowClosesAt: new Date('2027-03-15T17:00:00Z'),
    });
    expect(coldSendWindow({...delivery, weekdays: [7], startMinute: 120, endMinute: 240},
      {timezone: 'America/New_York'}, start)).toEqual({
      scheduledFor: new Date('2027-03-14T07:00:00Z'), smtpWindowClosesAt: new Date('2027-03-14T08:00:00Z'),
    });
  });
});

async function seedAgent(fallback = false) {
  const fixture = await seed();
  const {projectId, template, config, first, run} = fixture;
  vi.setSystemTime(firstDue);
  vi.stubEnv('AGENT_HEADER_ENCRYPTION_KEY', 'ab'.repeat(32));
  const agent = await AgentService.create(projectId, {name: 'Fixture Agent', url: 'https://agent.fixture.test/invoke',
    timeoutSeconds: 90, headers: {Authorization: 'Bearer fixture-only', 'Idempotency-Key': 'invalid-override'}});
  const agentConfig = {...config, content: {mode: 'AGENT', agentId: agent.id,
    fallback: fallback ? {mode: 'TEMPLATE', templateId: template.id} : {mode: 'FAIL'}}};
  await prisma.workflowStep.update({where: {id: first.id}, data: {config: agentConfig}});
  const tick = () => WorkflowExecutionService.processStepExecution(run.id, first.id);
  const visit = () => prisma.workflowStepExecution.findFirstOrThrow({where: {executionId: run.id, stepId: first.id}});
  const wake = vi.spyOn(QueueService, 'queueWorkflowStep').mockRejectedValue(new Error('fixture lost workflow job'));
  const fetch = vi.spyOn(WorkflowExecutionService, 'safeExternalFetch').mockImplementation(async (_url, options) => {
    const committed = await visit();
    const payload = JSON.parse(String(options.body));
    expect(committed).toMatchObject({id: payload.idempotencyKey, status: 'WAITING', agentDefinitionId: agent.id});
    expect(committed.callbackTokenHash).toMatch(/^[a-f0-9]{64}$/);
    expect(committed.agentTriggerAttempts).toBeGreaterThan(0);
    expect((await fixture.loadRun()).emailAccountId).toBe(fixture.account.id);
    return new Response(null, {status: 202});
  });
  const callback = async (overrides?: Partial<AgentCallback>) => {
    const {id} = await visit();
    return {
      token: AgentService.callbackCredential('workflow', projectId, id).token,
      payload: {version: 1, type: 'completed', success: true, eventId: 'completed-fixture', idempotencyKey: id,
        data: {subject: 'Generated subject', body: '<p>Generated<script>fixture()</script></p>'}, ...overrides} satisfies AgentCallback,
    };
  };
  const complete = async (overrides?: Partial<AgentCallback>) => {
    const {token, payload} = await callback(overrides);
    return AgentService.handleCallback(token, payload);
  };
  return {...fixture, agent, agentConfig, tick, visit, wake, fetch, callback, complete};
}

const advanceSeconds = (seconds: number) => vi.setSystemTime(new Date(firstDue.getTime() + seconds * 1000));

describe('durable workflow Agent continuation', () => {
  it('finishes the legacy sweep while an account recovery job is stalled in the Agent consumer', async () => {
    const f = await seedAgent();
    f.wake.mockRestore();
    await prisma.workflowExecution.update({where: {id: f.run.id}, data: {coldNextActionAt: firstDue}});
    const legacy = await prisma.email.create({data: {
      projectId: f.projectId, contactId: f.contact.id, sourceType: 'TRANSACTIONAL', status: 'SCHEDULED',
      scheduledFor: start, subject: 'Legacy fixture', body: 'Legacy fixture', from: 'sender@fixture.test',
    }});
    let releaseAgent!: () => void;
    const stall = new Promise<void>(resolve => { releaseAgent = resolve; });
    f.fetch.mockImplementation(async () => {
      await stall;
      return new Response(null, {status: 202});
    });
    const recoveryWorker = createAccountEmailRecoveryWorker();
    const legacyWorker = createScheduledEmailSweepWorker();
    const recoveryEvents = new QueueEvents(accountEmailRecoveryQueue.name, {connection: accountEmailRecoveryQueue.opts.connection});
    const legacyEvents = new QueueEvents(scheduledEmailSweepQueue.name, {connection: scheduledEmailSweepQueue.opts.connection});
    let workflowWorker: ReturnType<typeof createWorkflowWorker> | undefined;
    try {
      const recovery = await accountEmailRecoveryQueue.add('recover-account-email', {});
      expect(await recovery.waitUntilFinished(recoveryEvents, 10_000)).toMatchObject({queuedWorkflows: 1});
      expect(f.fetch).not.toHaveBeenCalled();
      workflowWorker = createWorkflowWorker();
      await vi.waitFor(() => expect(f.fetch).toHaveBeenCalledOnce(), {timeout: 10_000});
      const sweep = await scheduledEmailSweepQueue.add('sweep-overdue-scheduled-emails', {});
      expect(await sweep.waitUntilFinished(legacyEvents, 10_000)).toEqual({requeued: 1});
      expect(await emailQueue.getJob(`email-sweep-${legacy.id}`)).toBeDefined();
      expect(f.sendMail).not.toHaveBeenCalled();
    } finally {
      releaseAgent();
      await Promise.all([workflowWorker?.close(), recoveryWorker.close(), legacyWorker.close(), recoveryEvents.close(), legacyEvents.close()]);
      await (await emailQueue.getJob(`email-sweep-${legacy.id}`))?.remove();
    }
  });

  it('commits before egress, accepts one signed result, and recovers both lost jobs without a second touch', async () => {
    const f = await seedAgent();
    await Promise.all([f.tick(), f.tick(), f.tick()]);
    expect(f.fetch).toHaveBeenCalledOnce();
    const visit = await f.visit();
    expect(visit).toMatchObject({status: 'WAITING', callbackTerminalAt: null, agentTriggerAttempts: 1,
      agentTriggerAcceptedAt: firstDue});
    const [, trigger] = f.fetch.mock.calls[0]!;
    expect(trigger.headers).toEqual({Authorization: 'Bearer fixture-only', 'content-type': 'application/json', 'idempotency-key': visit.id});
    const {token, payload} = await f.callback({data: {subject: 'Generated subject', body: '<p>Generated<script>fixture()</script></p>',
      metadata: {stepExecutionId: randomUUID(), projectId: randomUUID()}}});
    expect(JSON.parse(String(trigger.body)).webhook).toMatchObject({headers: {Authorization: `Bearer ${token}`}, metadata: {stepExecutionId: visit.id}});
    class CallbackApi extends Server {
      constructor() {
        super();
        this.app.use(express.json({verify(req, _res, rawBody) { Object.assign(req, {rawBody}); }}));
        this.addControllers(new AgentCallbacks());
        const errors: ErrorRequestHandler = (error, _req, res, _next) => {
          res.status(error instanceof HttpException ? error.code : 500).json({error: error.message});
        };
        this.app.use(errors);
      }
      get application() { return this.app; }
    }
    const api = request(new CallbackApi().application);
    const post = (event: AgentCallback, valid = true) => {
      const raw = JSON.stringify(event);
      const timestamp = String(Date.now() / 1000);
      const signature = createHmac('sha256', valid ? token : 'wrong').update(`${timestamp}.${raw}`).digest('hex');
      return api.post('/callbacks/agents').set('Authorization', `Bearer ${token}`).set('Content-Type', 'application/json')
        .set('x-plunk-timestamp', timestamp).set('x-plunk-signature', signature).send(raw);
    };
    expect((await post(payload, false)).status).not.toBe(200);
    expect((await post({...payload, idempotencyKey: randomUUID()})).status).not.toBe(200);
    const both = await Promise.all([post(payload), post(payload)]);
    expect(both.map(response => ({status: response.status, error: response.body.error}))).toEqual([{status: 200}, {status: 200}]);
    expect(both.map(response => response.body.duplicate === true).sort()).toEqual([false, true]);
    expect((await post({...payload, eventId: 'different-fixture'})).status).not.toBe(200);
    expect((await post({...payload, data: {subject: 'Conflicting', body: '<p>Generated</p>'}})).status).not.toBe(200);
    expect(f.wake).toHaveBeenCalledOnce();
    expect(await f.visit()).toMatchObject({status: 'WAITING', agentOutcome: 'GENERATED',
      agentResult: {subject: 'Generated subject', body: '<p>Generated</p>'}});
    expect(await f.emails()).toEqual([]);
    expect(f.sendMail).not.toHaveBeenCalled();
    f.enqueue.mockRejectedValueOnce(new Error('fixture lost email job'));
    await Promise.all([processDueWorkflowSteps(), f.tick(), f.tick()]);
    const [email] = await f.emails();
    expect(await f.emails()).toHaveLength(1);
    expect(email).toMatchObject({status: 'SCHEDULED', workflowStepExecutionId: visit.id, agentId: f.agent.id,
      templateId: null, subject: 'Generated subject', body: '<p>Generated</p>', sentAt: null});
    expect(await f.loadRun()).toMatchObject({currentStepId: f.first.id, status: 'WAITING'});
    expect(f.sendMail).not.toHaveBeenCalled();
    advanceSeconds(300);
    expect(await processDueWorkflowSteps()).toBe(1);
    const dispatches = await Promise.allSettled([processEmailJob(email!.id), processEmailJob(email!.id)]);
    expect(dispatches.some(result => result.status === 'fulfilled')).toBe(true);
    for (const result of dispatches) {
      // The existing serializable SMTP claim may ask the losing worker to retry its job.
      if (result.status === 'rejected') expect(result.reason).toMatchObject({code: 'P2034'});
    }
    await processEmailJob(email!.id);
    expect(f.sendMail).toHaveBeenCalledOnce();
    expect((await f.emails())[0]).toMatchObject({status: 'SENT', smtpOutcome: 'ACCEPTED_BY_SMTP', deliveredAt: null});
    expect(await f.visit()).toMatchObject({status: 'WAITING'});
    advanceSeconds(600);
    await processDueWorkflowSteps();
    expect(await f.visit()).toMatchObject({status: 'COMPLETED', agentOutcome: 'GENERATED', output: {smtpOutcome: 'ACCEPTED_BY_SMTP'}});
    expect(await f.loadRun()).toMatchObject({currentStepId: f.second.id, coldDeferReason: 'CADENCE_DELAY'});
    const details = await WorkflowService.getExecution(f.projectId, f.workflow.id, f.run.id);
    expect(details.stepExecutions[0]).not.toHaveProperty('callbackTokenHash');
    expect(details.stepExecutions[0]).not.toHaveProperty('agentInvocation');
  });

  it('retries only three times with stable proof and payload, then uses the original fallback snapshot', async () => {
    const f = await seedAgent(true);
    f.fetch.mockRejectedValue(new Error('fixture transport failure with sensitive provider details'));
    await f.tick();
    expect(await f.visit()).toMatchObject({agentTriggerAttempts: 1, error: 'AGENT_TRIGGER_RETRY'});
    await prisma.template.update({where: {id: f.template.id}, data: {subject: 'Edited after invocation'}});
    await f.tick();
    expect(f.fetch).toHaveBeenCalledOnce();
    advanceSeconds(15);
    await Promise.all([processDueWorkflowSteps(), f.tick()]);
    advanceSeconds(45);
    await Promise.all([processDueWorkflowSteps(), f.tick()]);
    expect(f.fetch).toHaveBeenCalledTimes(3);
    expect(new Set(f.fetch.mock.calls.map(([, options]) => options.body)).size).toBe(1);
    const terminal = await f.visit();
    expect(terminal).toMatchObject({agentTriggerAttempts: 3, agentOutcome: 'TRIGGER_FAILED', error: 'AGENT_TRIGGER_FAILED'});
    await expect(f.complete()).rejects.toThrow('terminal');
    await processDueWorkflowSteps();
    const [fallback] = await f.emails();
    expect(fallback).toMatchObject({agentId: f.agent.id, templateId: f.template.id, subject: 'Hello Taylor'});
    await processEmailJob(fallback!.id);
    expect(f.sendMail).toHaveBeenCalledOnce();
    expect((await f.emails())[0]).toMatchObject({status: 'SENT', smtpOutcome: 'ACCEPTED_BY_SMTP'});
  });

  it('recovers an abandoned trigger claim and lets a failed callback select the fallback', async () => {
    const f = await seedAgent(true);
    // Simulate a worker dying after committing its first attempt, before any HTTP result is recorded.
    const interrupted = new Error('fixture worker interrupted after claim');
    const post = vi.spyOn(AgentService, 'postInvocation').mockRejectedValueOnce(interrupted);
    await expect(f.tick()).rejects.toThrow(interrupted.message);
    const claimed = await f.visit();
    expect(claimed).toMatchObject({status: 'WAITING', agentTriggerAttempts: 1, callbackTerminalAt: null, agentTriggerAcceptedAt: null});
    expect(f.fetch).not.toHaveBeenCalled();
    const original = post.mock.calls[0]![1];
    expect(await processDueWorkflowSteps()).toBe(0);
    advanceSeconds(15);
    await Promise.all([processDueWorkflowSteps(), f.tick()]);
    expect(f.fetch).toHaveBeenCalledOnce();
    expect(post.mock.calls[1]![1]).toMatchObject({token: original.token, idempotencyKey: claimed.id, context: original.context});
    const failure = {type: 'failed', success: false, data: undefined, error: 'fixture-only remote diagnostic'} as const;
    expect(await f.complete(failure)).toEqual({acknowledged: true});
    expect(await f.complete(failure)).toEqual({acknowledged: true, duplicate: true});
    expect(await f.visit()).toMatchObject({agentOutcome: 'FAILED', agentTriggerAttempts: 2, error: 'AGENT_GENERATION_FAILED'});
    expect(await f.emails()).toEqual([]);
    await processDueWorkflowSteps();
    const [fallback] = await f.emails();
    expect(fallback).toMatchObject({subject: 'Hello Taylor', templateId: f.template.id, smtpAttemptCount: 0});
    await WorkflowService.setPaused(f.projectId, f.workflow.id, f.run.id, true, f.user.id);
    await processEmailJob(fallback!.id);
    expect(f.sendMail).not.toHaveBeenCalled();
    expect((await f.emails())[0]).toMatchObject({status: 'SCHEDULED', smtpAttemptCount: 0, smtpSubmissionStartedAt: null});
  });

  it.each([false, true])('rejects an expired callback racing the sweep (fallback=%s)', async hasFallback => {
    const f = await seedAgent(hasFallback);
    await f.tick();
    advanceSeconds(90);
    const [callback] = await Promise.allSettled([f.complete(), processDueWorkflowSteps(), f.tick()]);
    expect(callback.status).toBe('rejected');
    expect(await f.visit()).toMatchObject({agentOutcome: 'TIMED_OUT', callbackEventId: null, error: 'AGENT_CALLBACK_TIMEOUT'});
    expect(await f.emails()).toHaveLength(hasFallback ? 1 : 0);
    expect(await f.loadRun()).toMatchObject(hasFallback ? {status: 'WAITING'} : {status: 'FAILED', exitReason: 'AGENT_CALLBACK_TIMEOUT'});
    expect(f.fetch).toHaveBeenCalledOnce();
  });

  it('commits a fast callback despite a failing trigger response and defers materialization while paused', async () => {
    const f = await seedAgent(true);
    f.fetch.mockImplementationOnce(async () => {
      await WorkflowService.setPaused(f.projectId, f.workflow.id, f.run.id, true, f.user.id);
      expect(await f.complete()).toEqual({acknowledged: true});
      return new Response(null, {status: 503});
    });
    await f.tick();
    expect(await f.visit()).toMatchObject({agentOutcome: 'GENERATED', agentTriggerAttempts: 1});
    expect(f.wake).not.toHaveBeenCalled();
    expect(await processDueWorkflowSteps()).toBe(0);
    expect(await f.emails()).toEqual([]);
    await WorkflowService.setPaused(f.projectId, f.workflow.id, f.run.id, false, f.user.id);
    expect(await processDueWorkflowSteps()).toBe(1);
    expect((await f.emails())[0]).toMatchObject({subject: 'Generated subject', emailAccountId: f.account.id});
  });

  it.each(['operator', 'bulk', 'reply'])('serializes %s cancellation with callback acceptance', async kind => {
    const f = await seedAgent(true);
    await f.tick();
    const stop = () => kind === 'operator' ? WorkflowService.cancelExecution(f.projectId, f.workflow.id, f.run.id) :
      kind === 'bulk' ? WorkflowService.cancelAllExecutions(f.projectId, f.workflow.id) :
        prisma.$transaction(tx => WorkflowExecutionService.stopOnAccountReply(tx, {projectId: f.projectId,
          accountId: f.account.id, contactId: f.contact.id, executionId: f.run.id}));
    const results = await Promise.allSettled([stop(), f.complete()]);
    expect(results[0]!.status).toBe('fulfilled');
    const ended = await f.visit();
    expect(ended.callbackTerminalAt).not.toBeNull();
    expect(ended.agentOutcome).toBe(results[1]!.status === 'fulfilled' ? 'GENERATED' : 'CANCELLED');
    expect(await f.loadRun()).toMatchObject({status: 'CANCELLED', coldNextActionAt: null});
    await processDueWorkflowSteps();
    await f.tick();
    expect(await f.emails()).toEqual([]);
  });

  it('rejects cross-project Agent and fallback IDs at save and runtime', async () => {
    const f = await seedAgent(true);
    const {project: other} = await factories.createUserWithProject();
    const foreignAgent = await prisma.agent.create({data: {projectId: other.id, name: 'Foreign', url: 'https://other.fixture.test'}});
    const foreignTemplate = await prisma.template.create({data: {projectId: other.id, name: 'Foreign', subject: 'Other',
      body: '<p>Other</p>', type: 'COLD', from: 'other@sender.fixture.test'}});
    for (const [content, reason] of [
      [{...f.agentConfig.content, agentId: foreignAgent.id}, 'INVALID_COLD_AGENT'],
      [{...f.agentConfig.content, fallback: {mode: 'TEMPLATE', templateId: foreignTemplate.id}}, 'INVALID_COLD_AGENT_FALLBACK'],
    ] as const) {
      const config = {...f.agentConfig, content};
      await expect(WorkflowService.addStep(f.projectId, f.workflow.id, {type: 'SEND_EMAIL', name: 'Invalid', config,
        position: {x: 0, y: 0}})).rejects.toThrow(reason);
      await prisma.workflowStep.update({where: {id: f.first.id}, data: {config}});
      const run = await prisma.workflowExecution.create({data: {workflowId: f.workflow.id, currentStepId: f.first.id, contactId: f.contact.id}});
      await WorkflowExecutionService.processStepExecution(run.id, f.first.id);
      expect(await prisma.workflowExecution.findUnique({where: {id: run.id}})).toMatchObject({status: 'FAILED', exitReason: reason});
    }
    expect(f.fetch).not.toHaveBeenCalled();
  });

  it('does not create or dispatch an email from invalid or tampered generated content', async () => {
    const f = await seedAgent();
    await f.tick();
    await expect(f.complete({data: {subject: 'Injected\r\nheader', body: '<p>Ok</p>'}})).rejects.toThrow('invalid');
    expect(await f.visit()).toMatchObject({callbackTerminalAt: null});
    await f.complete();
    await processDueWorkflowSteps();
    const [email] = await f.emails();
    await prisma.email.update({where: {id: email!.id}, data: {subject: 'Changed after persistence'}});
    await processEmailJob(email!.id);
    expect(f.sendMail).not.toHaveBeenCalled();
  });
});
