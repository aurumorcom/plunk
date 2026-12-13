import {createHash} from 'node:crypto';

import {EmailAccountSchemas} from '@plunk/shared';
import {Worker} from 'bullmq';
import signale from 'signale';

import {prisma} from '../database/prisma.js';
import {EmailAccountService} from '../services/EmailAccountService.js';
import {imapReconcileQueue, inboundEmailQueue, type ImapReconcileJob} from '../services/QueueService.js';

const PAGE_SIZE = 50;

export async function enqueueImapFolder(projectId: string, accountId: string, folder: string) {
  const id = createHash('sha256').update(JSON.stringify([projectId, accountId, folder])).digest('hex');
  await imapReconcileQueue.add('reconcile-folder', {kind: 'folder', projectId, accountId, folder}, {jobId: `imap-folder-${id}`});
}

export async function processImapReconcileJob(data: ImapReconcileJob) {
  if (data.kind === 'folder') {
    // Discovery commits before the Redis call. A later scan includes pending receipts
    // again, even if an earlier enqueue failed or a previous job exhausted retries.
    const discovered = await EmailAccountService.reconcileImapFolder(data.projectId, data.accountId, data.folder);
    const replays = await EmailAccountService.findImapReplayReceipts(data.projectId, data.accountId, data.folder);
    const ids = [...new Set([...discovered, ...replays])];
    if (ids.length) {
      await inboundEmailQueue.addBulk(ids.map(receiptId => ({name: 'process-receipt', data: {receiptId}, opts: {jobId: `imap-receipt-${receiptId}`}})));
    }
    return;
  }

  const accounts = await prisma.emailAccount.findMany({
    where: {status: 'ACTIVE', inboundEnabled: true, imapVerifiedAt: {not: null}, project: {disabled: false},
      ...(data.after ? {id: {gt: data.after}} : {})},
    take: PAGE_SIZE, orderBy: {id: 'asc'}, select: {id: true, projectId: true, imapConfig: true},
  });
  for (const account of accounts) {
    const config = EmailAccountSchemas.update.safeParse({imap: account.imapConfig});
    if (!config.success) continue;
    for (const folder of config.data.imap?.folders ?? []) await enqueueImapFolder(account.projectId, account.id, folder);
  }
  const after = accounts.at(-1)?.id;
  if (accounts.length === PAGE_SIZE && after) {
    await imapReconcileQueue.add('sweep-accounts-page', {kind: 'sweep', after}, {jobId: `imap-sweep-${after}`});
  }
}

export function createImapReconcileWorker() {
  const worker = new Worker<ImapReconcileJob>(imapReconcileQueue.name, job => processImapReconcileJob(job.data), {
    connection: imapReconcileQueue.opts.connection, concurrency: 2,
  });
  worker.on('failed', job => signale.warn(`[MAILBOX] Reconciliation job ${job?.id ?? 'unknown'} failed`));
  worker.on('error', () => signale.error('[MAILBOX] Reconciliation queue worker error'));
  return worker;
}
