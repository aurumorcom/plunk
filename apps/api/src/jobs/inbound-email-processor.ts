import {Worker} from 'bullmq';
import signale from 'signale';

import {EmailService} from '../services/EmailService.js';
import {inboundEmailQueue} from '../services/QueueService.js';

export async function processInboundEmailJob(receiptId: string) {
  const result = await EmailService.processImapReceipt(receiptId);
  // Leave the durable receipt pending. BullMQ retries briefly; the next scan
  // rediscovers it if the mailbox was still busy on the last attempt.
  if (result.state === 'DEFERRED') throw new Error('IMAP_RECEIPT_DEFERRED');
  return result;
}

export function createInboundEmailWorker() {
  const worker = new Worker<{receiptId: string}>(inboundEmailQueue.name, job => processInboundEmailJob(job.data.receiptId), {
    connection: inboundEmailQueue.opts.connection, concurrency: 4,
  });
  worker.on('failed', job => signale.warn(`[MAILBOX] Receipt job ${job?.id ?? 'unknown'} failed`));
  worker.on('error', () => signale.error('[MAILBOX] Inbound queue worker error'));
  return worker;
}
