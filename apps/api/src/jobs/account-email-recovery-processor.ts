import {CampaignStatus, Prisma, WorkflowExecutionStatus} from '@plunk/db';
import {Worker} from 'bullmq';
import signale from 'signale';

import {prisma} from '../database/prisma.js';
import {EmailService} from '../services/EmailService.js';
import {ACCOUNT_EMAIL_RECOVERY_INTERVAL_MS, accountEmailRecoveryQueue, QueueService} from '../services/QueueService.js';

import {requeueOverdueScheduledEmails} from './scheduled-email-sweep-processor.js';

const LOG = '[ACCOUNT-EMAIL-RECOVERY]';
const ENQUEUE_CONCURRENCY = 4;

async function enqueueDue<T extends {id: string}>(
  kind: string,
  rows: T[],
  enqueue: (row: T) => Promise<unknown>,
): Promise<number> {
  let queued = 0;
  for (let index = 0; index < rows.length; index += ENQUEUE_CONCURRENCY) {
    await Promise.all(
      rows.slice(index, index + ENQUEUE_CONCURRENCY).map(async row => {
        try {
          await enqueue(row);
          queued++;
        } catch (error) {
          signale.error(`${LOG} Could not queue ${kind} ${row.id}:`, error);
        }
      }),
    );
  }
  return queued;
}

async function recoverWorkflows(now: Date, epoch: number) {
  const due = await prisma.workflowExecution.findMany({
    where: {
      coldPausedAt: null,
      coldNextActionAt: {lte: now},
      status: {in: [WorkflowExecutionStatus.RUNNING, WorkflowExecutionStatus.WAITING]},
      currentStepId: {not: null},
    },
    orderBy: [{coldNextActionAt: 'asc'}, {id: 'asc'}],
    take: 100,
    select: {id: true, currentStepId: true, coldNextActionAt: true},
  });
  const actions = due.flatMap(({id, currentStepId, coldNextActionAt}) =>
    currentStepId !== null && coldNextActionAt !== null ? [{id, currentStepId, coldNextActionAt}] : [],
  );
  const queued = await enqueueDue('workflow', actions, run =>
    QueueService.queueWorkflowStep(
      run.id,
      run.currentStepId,
      0,
      `account-recovery-workflow-${run.id}-${run.currentStepId}-${+run.coldNextActionAt}-${epoch}`,
    ),
  );
  return {selected: due.length, queued};
}

async function recoverCampaigns(now: Date, epoch: number) {
  const due = await prisma.campaign.findMany({
    where: {
      // A legacy campaign would take the SES branch of the shared batch consumer.
      accountBroadcastConfig: {not: Prisma.AnyNull},
      accountBroadcastNextAt: {lte: now},
      accountBroadcastPausedAt: null,
      status: {in: [CampaignStatus.SCHEDULED, CampaignStatus.SENDING]},
    },
    orderBy: [{accountBroadcastNextAt: 'asc'}, {id: 'asc'}],
    take: 20,
    select: {id: true, accountBroadcastNextAt: true},
  });
  const actions = due.flatMap(({id, accountBroadcastNextAt}) =>
    accountBroadcastNextAt !== null ? [{id, accountBroadcastNextAt}] : [],
  );
  return enqueueDue('campaign', actions, campaign =>
    QueueService.queueCampaignBatch(
      {campaignId: campaign.id, batchNumber: 1, offset: 0, limit: 20},
      `account-recovery-campaign-${campaign.id}-${+campaign.accountBroadcastNextAt}-${epoch}`,
    ),
  );
}

async function subpass<T>(name: string, run: () => Promise<T>, fallback: T): Promise<T> {
  try {
    return await run();
  } catch (error) {
    signale.error(`${LOG} ${name} failed; the next sweep will retry:`, error);
    return fallback;
  }
}

/** Recover from durable deadlines without running any delivery or Agent work inline. */
export async function recoverAccountEmail(now = new Date()) {
  // Keep one job per durable action in an epoch, but do not let a retained terminal job
  // hide a still-due action in a later sweep. The normal consumers recheck state under lock.
  const epoch = Math.floor(+now / ACCOUNT_EMAIL_RECOVERY_INTERVAL_MS);
  const [classifiedClaims, workflows, queuedCampaigns, requeuedScheduled] = await Promise.all([
    subpass('SMTP classification', () => EmailService.recoverStaleAccountDispatches(), 0),
    subpass('workflow recovery', () => recoverWorkflows(now, epoch), {selected: 0, queued: 0}),
    subpass('campaign recovery', () => recoverCampaigns(now, epoch), 0),
    subpass('scheduled email recovery', () => requeueOverdueScheduledEmails({scope: 'account'}), 0),
  ]);
  if (classifiedClaims) signale.warn(`${LOG} Classified ${classifiedClaims} stale SMTP claims without resending`);
  return {
    classifiedClaims,
    selectedWorkflows: workflows.selected,
    queuedWorkflows: workflows.queued,
    queuedCampaigns,
    requeuedScheduled,
  };
}

export function createAccountEmailRecoveryWorker(): Worker<Record<string, never>> {
  const worker = new Worker<Record<string, never>>(accountEmailRecoveryQueue.name, () => recoverAccountEmail(), {
    connection: accountEmailRecoveryQueue.opts.connection,
    concurrency: 1,
  });
  worker.on('failed', (job, error) => signale.error(`${LOG} Job ${job?.id} failed:`, error));
  worker.on('error', error => signale.error(`${LOG} Worker error:`, error));
  return worker;
}
