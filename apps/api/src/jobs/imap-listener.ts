import {createServer} from 'node:http';
import {pathToFileURL} from 'node:url';

import {EmailAccountSchemas} from '@plunk/shared';
import signale from 'signale';

import {prisma} from '../database/prisma.js';
import {EmailAccountService} from '../services/EmailAccountService.js';
import {imapReconcileQueue, QueueService} from '../services/QueueService.js';
import {enqueueImapFolder} from './imap-reconcile-processor.js';

type Folder = {projectId: string; accountId: string; folder: string};

/** Keep queue handoff outside the lease lifetime, including on reconnect. */
export async function observeAndReconcile(target: Folder, signal: AbortSignal) {
  const {projectId, accountId, folder} = target;
  let observed = false;
  try {
    observed = await EmailAccountService.observeImapFolder(projectId, accountId, folder, signal);
  } catch (error) {
    if (!signal.aborted) await enqueueImapFolder(projectId, accountId, folder);
    throw error;
  }
  if (observed && !signal.aborted) await enqueueImapFolder(projectId, accountId, folder);
  return observed;
}

async function start() {
  if (process.env.EMAIL_ACCOUNT_IMAP_JOBS_ENABLED !== 'true') throw new Error('IMAP jobs must be enabled for the connector');
  const controller = new AbortController();
  const {signal} = controller;
  const capacity = Number(process.env.IMAP_CONNECTOR_MAX_SESSIONS ?? 8);
  if (!Number.isInteger(capacity) || capacity < 1 || capacity > 64) throw new Error('Invalid IMAP connector session limit');
  let lastHealthyCycle = 0;
  let activeObservations = 0;
  let observationFailures = 0;
  let dependencyFailures = 0;
  const health = createServer((request, response) => {
    if (request.method !== 'GET') return response.writeHead(405).end();
    const ready = !signal.aborted && Date.now() - lastHealthyCycle < 120000;
    if (request.url === '/live') return response.writeHead(200).end();
    if (request.url === '/ready') return response.writeHead(ready ? 200 : 503).end();
    if (request.url === '/metrics') {
      return response.writeHead(200, {'Content-Type': 'text/plain; version=0.0.4', 'Cache-Control': 'no-store'}).end([
        `plunk_imap_connector_ready ${Number(ready)}`,
        `plunk_imap_connector_session_limit ${capacity}`,
        `plunk_imap_connector_active_observations ${activeObservations}`,
        `plunk_imap_connector_observation_failures_total ${observationFailures}`,
        `plunk_imap_connector_dependency_failures_total ${dependencyFailures}`,
        '',
      ].join('\n'));
    }
    return response.writeHead(404).end();
  });
  health.on('error', () => { signale.error('[MAILBOX] Connector health endpoint failed'); controller.abort(); process.exitCode = 1; });
  health.listen(8091, '127.0.0.1');
  const requestShutdown = () => {
    controller.abort();
    // A Redis reconnect or DB network partition can prevent graceful completion.
    // Exiting closes sockets; an unreleased folder lease then expires in the DB.
    setTimeout(() => process.exit(1), 30000).unref();
  };
  for (const event of ['SIGTERM', 'SIGINT'] as const) process.once(event, requestShutdown);
  const delay = (ms: number) => new Promise<void>(resolve => {
    if (signal.aborted) return resolve();
    const done = () => { clearTimeout(timer); signal.removeEventListener('abort', done); resolve(); };
    const timer = setTimeout(done, ms);
    signal.addEventListener('abort', done, {once: true});
  });
  let after: string | undefined;
  try {
    while (!signal.aborted) {
      try {
        const redis = await imapReconcileQueue.client;
        await redis.ping();
        const accounts = await prisma.emailAccount.findMany({
          where: {id: after ? {gt: after} : undefined, status: 'ACTIVE', inboundEnabled: true,
            imapVerifiedAt: {not: null}, imapCredentialCiphertext: {not: null}, project: {disabled: false}},
          orderBy: {id: 'asc'}, take: capacity, select: {id: true, projectId: true, imapConfig: true},
        });
        lastHealthyCycle = Date.now();
        after = accounts.length === capacity ? accounts.at(-1)?.id : undefined;
        await Promise.all(accounts.map(async account => {
          const config = EmailAccountSchemas.update.safeParse({imap: account.imapConfig});
          for (const folder of config.success ? config.data.imap?.folders ?? [] : []) {
            if (signal.aborted) break;
            activeObservations++;
            try {
              await observeAndReconcile({projectId: account.projectId, accountId: account.id, folder}, signal);
            } catch {
              if (!signal.aborted) observationFailures++;
            } finally {
              activeObservations--;
            }
          }
        }));
      } catch {
        if (!signal.aborted) dependencyFailures++;
      }
      // Keep a worker handoff window even when EXISTS notifications are constant.
      await delay(30000 + Math.floor(Math.random() * 5000));
    }
  } finally {
    health.close();
    await Promise.allSettled([QueueService.closeAll(), prisma.$disconnect()]);
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  void start().catch(() => { signale.error('[MAILBOX] Connector startup failed'); process.exit(1); });
}
