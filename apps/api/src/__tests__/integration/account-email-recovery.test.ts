import type {Prisma} from '@plunk/db';
import {QueueEvents} from 'bullmq';
import nodemailer from 'nodemailer';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';

import {factories, getPrismaClient} from '../../../../../test/helpers';
import {createAccountEmailRecoveryWorker} from '../../jobs/account-email-recovery-processor.js';
import {
  createScheduledEmailSweepWorker,
  requeueOverdueScheduledEmails,
} from '../../jobs/scheduled-email-sweep-processor.js';
import {createWorkflowWorker} from '../../jobs/workflow-processor-queue.js';
import {AgentService} from '../../services/AgentService.js';
import {
  ACCOUNT_EMAIL_RECOVERY_INTERVAL_MS,
  accountEmailRecoveryQueue,
  campaignQueue,
  emailQueue,
  QueueService,
  registerAccountEmailRecovery,
  scheduledEmailSweepQueue,
  workflowQueue,
} from '../../services/QueueService.js';
import {WorkflowExecutionService} from '../../services/WorkflowExecutionService.js';

const prisma = getPrismaClient();
const queues = [accountEmailRecoveryQueue, campaignQueue, emailQueue, scheduledEmailSweepQueue, workflowQueue];
const clearQueues = () => Promise.all(queues.map(queue => queue.obliterate()));

async function fixture() {
  const {project} = await factories.createUserWithProject();
  const contact = await factories.createContact({projectId: project.id});
  const workflow = await factories.createWorkflow({projectId: project.id, enabled: true});
  const step = await prisma.workflowStep.create({
    data: {
      workflowId: workflow.id,
      type: 'SEND_EMAIL',
      name: 'Fixture',
      position: {x: 0, y: 0},
      config: {},
    },
  });
  const due = new Date(Date.now() - 20 * 60_000);
  const run = await prisma.workflowExecution.create({
    data: {
      workflowId: workflow.id,
      contactId: contact.id,
      currentStepId: step.id,
      status: 'WAITING',
      coldSenderBound: true,
      coldNextActionAt: due,
    },
  });
  const campaign = await prisma.campaign.create({
    data: {
      projectId: project.id,
      name: 'Recovery fixture',
      from: 'sender@fixture.test',
      subject: 'Fixture',
      body: 'Fixture',
      status: 'SENDING',
      accountBroadcastConfig: {sender: {mode: 'FIXED', emailAccountId: 'fixture'}, content: {mode: 'STATIC'}},
      accountBroadcastNextAt: due,
    },
  });
  const email = (data: Partial<Prisma.EmailUncheckedCreateInput> = {}) =>
    prisma.email.create({
      data: {
        projectId: project.id,
        contactId: contact.id,
        from: 'sender@fixture.test',
        subject: 'Fixture',
        body: 'Fixture',
        sourceType: 'TRANSACTIONAL',
        status: 'SCHEDULED',
        scheduledFor: due,
        ...data,
      },
    });
  return {project, run, due, campaign, email};
}

function eventsFor(queue: (typeof queues)[number]) {
  return new QueueEvents(queue.name, {connection: queue.opts.connection});
}

beforeEach(clearQueues);
afterEach(async () => {
  vi.restoreAllMocks();
  await clearQueues();
});

describe('account email recovery (PostgreSQL and Redis)', () => {
  it('upserts only one five-minute schedule across repeated registrations', async () => {
    await Promise.all([registerAccountEmailRecovery(), registerAccountEmailRecovery()]);
    await registerAccountEmailRecovery();
    expect(await accountEmailRecoveryQueue.getJobSchedulers()).toEqual([
      expect.objectContaining({key: 'account-email-recovery-repeatable', every: ACCOUNT_EMAIL_RECOVERY_INTERVAL_MS}),
    ]);
    expect(await accountEmailRecoveryQueue.getJobs(['waiting', 'delayed'])).toHaveLength(1);
  });

  it('partitions legacy, account, cadence and blocked broadcast work without provider calls', async () => {
    const f = await fixture();
    const paused = await prisma.campaign.create({
      data: {
        projectId: f.project.id,
        name: 'Paused',
        from: 'sender@fixture.test',
        subject: 'Fixture',
        body: 'Fixture',
        status: 'SENDING',
        accountBroadcastNextAt: f.due,
        accountBroadcastPausedAt: f.due,
      },
    });
    const inactive = await prisma.campaign.create({
      data: {
        projectId: f.project.id,
        name: 'Inactive',
        from: 'sender@fixture.test',
        subject: 'Fixture',
        body: 'Fixture',
        status: 'CANCELLED',
      },
    });
    const legacyCampaign = await prisma.campaign.create({
      data: {
        projectId: f.project.id,
        name: 'Legacy',
        from: 'sender@fixture.test',
        subject: 'Fixture',
        body: 'Fixture',
        status: 'SENDING',
        accountBroadcastNextAt: f.due,
      },
    });
    const [legacy, generic, broadcast, cadence, nonCadence, pausedEmail, inactiveEmail, stale] = await Promise.all([
      f.email(),
      f.email({requiresAccountSmtp: true}),
      f.email({requiresAccountSmtp: true, campaignId: f.campaign.id}),
      f.email({requiresAccountSmtp: true, workflowExecutionId: f.run.id, sourceType: 'WORKFLOW'}),
      f.email({requiresAccountSmtp: true, workflowExecutionId: f.run.id, sourceType: 'TRANSACTIONAL'}),
      f.email({requiresAccountSmtp: true, campaignId: paused.id}),
      f.email({requiresAccountSmtp: true, campaignId: inactive.id}),
      f.email({
        requiresAccountSmtp: true,
        status: 'SENDING',
        updatedAt: f.due,
        smtpOutcome: 'SUBMISSION_STARTED',
        smtpSubmissionStartedAt: f.due,
      }),
    ]);
    const disabled = await fixture();
    await prisma.project.update({where: {id: disabled.project.id}, data: {disabled: true}});
    await prisma.campaign.update({where: {id: disabled.campaign.id}, data: {accountBroadcastNextAt: null}});
    await prisma.workflowExecution.update({where: {id: disabled.run.id}, data: {coldPausedAt: f.due}});
    const disabledEmail = await disabled.email({requiresAccountSmtp: true});
    const smtp = vi.spyOn(nodemailer, 'createTransport').mockImplementation(() => {
      throw new Error('Unexpected SMTP invocation in sweep');
    });
    const agent = vi
      .spyOn(AgentService, 'postInvocation')
      .mockRejectedValue(new Error('Unexpected Agent invocation in sweep'));
    const workflowAgent = vi
      .spyOn(WorkflowExecutionService, 'safeExternalFetch')
      .mockRejectedValue(new Error('Unexpected workflow Agent invocation in sweep'));
    const legacyEvents = eventsFor(scheduledEmailSweepQueue);
    const accountEvents = eventsFor(accountEmailRecoveryQueue);
    const legacyWorker = createScheduledEmailSweepWorker();
    const accountWorker = createAccountEmailRecoveryWorker();
    try {
      const legacyTick = await scheduledEmailSweepQueue.add('sweep-overdue-scheduled-emails', {});
      expect(await legacyTick.waitUntilFinished(legacyEvents, 5_000)).toEqual({requeued: 1});
      expect((await emailQueue.getJobs(['prioritized'])).map(job => job.id)).toEqual([`email-sweep-${legacy.id}`]);
      expect((await prisma.email.findUniqueOrThrow({where: {id: stale.id}})).smtpOutcome).toBe('SUBMISSION_STARTED');
      expect(await workflowQueue.count()).toBe(0);
      expect(await campaignQueue.count()).toBe(0);

      const accountTick = await accountEmailRecoveryQueue.add('recover-account-email', {});
      expect(await accountTick.waitUntilFinished(accountEvents, 5_000)).toEqual({
        classifiedClaims: 1,
        selectedWorkflows: 1,
        queuedWorkflows: 1,
        queuedCampaigns: 1,
        requeuedScheduled: 3,
      });
      expect((await campaignQueue.getJobs(['waiting'])).map(job => job.data.campaignId)).toEqual([f.campaign.id]);
      expect(await prisma.campaign.findUniqueOrThrow({where: {id: legacyCampaign.id}})).toEqual(legacyCampaign);
      expect(new Set((await emailQueue.getJobs(['prioritized'])).map(job => job.id))).toEqual(
        new Set([
          `email-sweep-${legacy.id}`,
          `email-sweep-${generic.id}`,
          `email-sweep-${nonCadence.id}`,
          `account-broadcast-email-${broadcast.id}`,
        ]),
      );
      for (const row of [cadence, pausedEmail, inactiveEmail, disabledEmail]) {
        expect(await prisma.email.findUniqueOrThrow({where: {id: row.id}})).toEqual(row);
      }
      expect(await prisma.email.findUniqueOrThrow({where: {id: stale.id}})).toMatchObject({
        status: 'SENDING',
        smtpOutcome: 'AMBIGUOUS',
        smtpSubmissionStartedAt: f.due,
      });
      expect(smtp).not.toHaveBeenCalled();
      expect(agent).not.toHaveBeenCalled();
      expect(workflowAgent).not.toHaveBeenCalled();
    } finally {
      await Promise.all([legacyWorker.close(), accountWorker.close(), legacyEvents.close(), accountEvents.close()]);
    }
  });

  it('deduplicates within an epoch and retries a retained or lost handoff after worker restart', async () => {
    const f = await fixture();
    const generic = await f.email({requiresAccountSmtp: true});
    const due = f.due; // The persisted timestamps must not move when Redis writes fail or jobs disappear.
    const now = Math.floor(Date.now() / ACCOUNT_EMAIL_RECOVERY_INTERVAL_MS) * ACCOUNT_EMAIL_RECOVERY_INTERVAL_MS;
    const campaignEnqueue = vi
      .spyOn(QueueService, 'queueCampaignBatch')
      .mockRejectedValueOnce(new Error('fixture enqueue failure'));
    const recoveryEvents = eventsFor(accountEmailRecoveryQueue);
    const workflowEvents = eventsFor(workflowQueue);
    const tick = async () =>
      (await accountEmailRecoveryQueue.add('recover-account-email', {})).waitUntilFinished(recoveryEvents, 5_000);
    let recovery = createAccountEmailRecoveryWorker();
    try {
      vi.setSystemTime(now);
      expect(await tick()).toMatchObject({
        selectedWorkflows: 1,
        queuedWorkflows: 1,
        queuedCampaigns: 0,
        requeuedScheduled: 1,
      });
      expect(await emailQueue.getJob(`email-sweep-${generic.id}`)).toBeDefined();
      expect(await tick()).toMatchObject({queuedCampaigns: 1});
      expect(await workflowQueue.count()).toBe(1);
      expect(await campaignQueue.count()).toBe(1);
      const [step] = await workflowQueue.getJobs(['waiting']);
      const [campaign] = await campaignQueue.getJobs(['waiting']);
      expect(step!.id).toBe(
        `account-recovery-workflow-${f.run.id}-${f.run.currentStepId}-${+due}-${now / ACCOUNT_EMAIL_RECOVERY_INTERVAL_MS}`,
      );
      expect(campaign!.id).toBe(
        `account-recovery-campaign-${f.campaign.id}-${+due}-${now / ACCOUNT_EMAIL_RECOVERY_INTERVAL_MS}`,
      );
      await campaign!.remove();

      // A pause after enqueue is enforced by the real consumer. The completed job stays in Redis.
      await prisma.workflowExecution.update({where: {id: f.run.id}, data: {coldPausedAt: due}});
      const workflow = createWorkflowWorker();
      try {
        await step!.waitUntilFinished(workflowEvents, 5_000);
        expect(await step!.getState()).toBe('completed');
      } finally {
        await workflow.close();
      }
      await prisma.workflowExecution.update({where: {id: f.run.id}, data: {coldPausedAt: null}});
      expect(await tick()).toMatchObject({selectedWorkflows: 1, queuedCampaigns: 1});
      expect(await workflowQueue.getJobs(['waiting'])).toHaveLength(0);
      expect(await campaignQueue.count()).toBe(1);
      const [replacement] = await campaignQueue.getJobs(['waiting']);
      expect(replacement!.id).toBe(campaign!.id);
      await replacement!.remove();
      await recovery.close();

      vi.setSystemTime(now + ACCOUNT_EMAIL_RECOVERY_INTERVAL_MS);
      recovery = createAccountEmailRecoveryWorker();
      expect(await tick()).toMatchObject({selectedWorkflows: 1, queuedWorkflows: 1, queuedCampaigns: 1});
      const [retriedStep] = await workflowQueue.getJobs(['waiting']);
      const [retriedCampaign] = await campaignQueue.getJobs(['waiting']);
      expect(retriedStep!.id).not.toBe(step!.id);
      expect(retriedCampaign!.id).not.toBe(campaign!.id);
      expect(await prisma.workflowExecution.findUniqueOrThrow({where: {id: f.run.id}})).toMatchObject({
        status: f.run.status,
        currentStepId: f.run.currentStepId,
        coldNextActionAt: due,
      });
      expect(await prisma.campaign.findUniqueOrThrow({where: {id: f.campaign.id}})).toEqual(f.campaign);
      expect(campaignEnqueue).toHaveBeenCalledTimes(4);
    } finally {
      vi.useRealTimers();
      await Promise.all([recovery.close(), recoveryEvents.close(), workflowEvents.close()]);
    }
  });

  it('caps the final overdue page by remaining capacity', async () => {
    const f = await fixture();
    const rows = await Promise.all(Array.from({length: 5}, () => f.email()));
    const ordered = rows.map(row => row.id).sort();
    expect(await requeueOverdueScheduledEmails({batchSize: 2, maxPerRun: 3})).toBe(3);
    expect((await emailQueue.getJobs(['prioritized'])).map(job => job.data.emailId).sort()).toEqual(
      ordered.slice(0, 3),
    );
  });
});
