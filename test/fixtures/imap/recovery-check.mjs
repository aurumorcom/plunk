import assert from 'node:assert/strict';
import {fork} from 'node:child_process';
import {once} from 'node:events';
import {access, writeFile} from 'node:fs/promises';
import {connect} from 'node:net';
import {setTimeout as delay} from 'node:timers/promises';
import {ImapFlow} from '/app/node_modules/imapflow/dist/cjs/imap-flow.js';
import {prisma} from '/app/apps/api/dist/database/prisma.js';
import {EmailAccountService as accounts} from '/app/apps/api/dist/services/EmailAccountService.js';
import {EmailService as emails} from '/app/apps/api/dist/services/EmailService.js';
import {processImapReconcileJob, enqueueImapFolder, createImapReconcileWorker} from '/app/apps/api/dist/jobs/imap-reconcile-processor.js';
import {createInboundEmailWorker} from '/app/apps/api/dist/jobs/inbound-email-processor.js';
import {inboundEmailQueue, QueueService} from '/app/apps/api/dist/services/QueueService.js';

let checks = 0;
const eq = (...args) => { assert.deepEqual(...args); checks++; };
const ok = (...args) => { assert.ok(...args); checks++; };
const host = 'mailbox.fixture.test';
const password = 'fixture-password';
const folder = 'Recovery';
const imap = {host, port: 993, security: 'TLS', username: 'recovery', authMethod: 'PASSWORD', folders: [folder]};
const redis = new URL(process.env.REDIS_URL);

async function until(label, fn, timeout = 40000) {
  const end = Date.now() + timeout;
  while (Date.now() < end) {
    const result = await fn();
    if (result) return result;
    await delay(100);
  }
  throw new Error(`Timed out: ${label}`);
}

async function tcpError() {
  return new Promise((resolve, reject) => {
    const socket = connect({host: redis.hostname, port: Number(redis.port)});
    socket.setTimeout(1000, () => socket.destroy(new Error('Redis TCP connect timed out')));
    socket.once('error', error => resolve(error.code));
    socket.once('connect', () => { socket.destroy(); reject(new Error('Fixture Redis still accepts TCP connections')); });
  });
}

async function interruptedReconcile(data) {
  inboundEmailQueue.on('error', () => {}); // Connection errors are expected while exercising the outage.
  const client = await inboundEmailQueue.waitUntilReady();
  // Gate after both production DB operations, not in place of the queue write.
  const findReplay = accounts.findImapReplayReceipts.bind(accounts);
  const go = once(process, 'message');
  accounts.findImapReplayReceipts = async (...args) => {
    const ids = await findReplay(...args);
    process.send('discovery-committed');
    await go;
    await until('queue connection drops', () => client.status !== 'ready');
    return ids;
  };
  const realAdd = inboundEmailQueue.addBulk.bind(inboundEmailQueue);
  inboundEmailQueue.addBulk = (...args) => {
    const pending = realAdd(...args);
    process.send('real-handoff-started');
    return pending;
  };
  await processImapReconcileJob(data);
  process.send('unexpected-handoff-success');
}

async function fixture() {
  eq(redis.hostname, 'redis.fixture.test');
  eq(redis.port, '6379');
  eq(new URL(process.env.DATABASE_URL).hostname, 'db.fixture.test');
  eq(process.env.AGENTS_ENABLED, 'false', 'AGENTS_ENABLED');
  const mail = new ImapFlow({host, port: 993, secure: true, auth: {user: imap.username, pass: password}, logger: false, disableAutoIdle: true});
  const workers = [];
  let project, user, child, childExit;
  try {
    await mail.connect();
    ok((await mail.mailboxCreate(folder)).created);
    const open = async () => {
      const box = await mail.mailboxOpen(folder, {readOnly: true});
      const epoch = String(box.uidValidity);
      const next = BigInt(box.uidNext);
      await mail.mailboxClose();
      return {epoch, next};
    };
    const tag = Date.now();
    user = await prisma.user.create({data: {email: `recovery-${tag}@fixture.test`, type: 'PASSWORD'}});
    project = await prisma.project.create({data: {name: `IMAP recovery ${tag}`, public: `recovery-public-${tag}`, secret: `recovery-secret-${tag}`}});
    await prisma.membership.create({data: {projectId: project.id, userId: user.id, role: 'OWNER'}});
    const domain = await prisma.domain.create({data: {projectId: project.id, domain: host, verified: true}});
    const from = `recovery-${tag}@${host}`;
    const account = await accounts.create(project.id, {userId: user.id, domainId: domain.id, from, imap, imapPassword: password});
    eq((await accounts.probe(project.id, account.id, 'imap')).ok, true);
    await prisma.emailAccount.update({where: {id: account.id}, data: {status: 'ACTIVE'}});
    const target = {projectId: project.id, accountId: account.id, folder};
    const sync = () => prisma.emailAccountSyncState.findUnique({where: {emailAccountId_folder: {emailAccountId: account.id, folder}}});
    const receipts = () => prisma.inboundMessageReceipt.findMany({where: {emailAccountId: account.id, folder}, orderBy: [{uidValidity: 'asc'}, {uid: 'asc'}]});
    const enqueue = () => enqueueImapFolder(project.id, account.id, folder);
    const scan = async () => {
      await until('mailbox lease released', async () => !(await sync())?.leaseExpiresAt);
      await processImapReconcileJob({kind: 'folder', ...target});
    };
    const id = n => `<${tag}-${n}@fixture.test>`;
    const append = async (n, subject = n) => {
      const result = await mail.append(folder, Buffer.from(`From: sender@fixture.test\r\nTo: ${from}\r\nSubject: ${subject}\r\nMessage-ID: ${id(n)}\r\n\r\nSynthetic mailbox message.\r\n`));
      ok(result.uid > 0);
      return BigInt(result.uid);
    };
    const checkpoint = async (epoch, uid) => {
      await until(`checkpoint ${epoch}:${uid}`, async () => {
        const state = await sync();
        return state?.uidValidity === epoch && state.lastContiguousProcessedUid === uid && !state.leaseExpiresAt;
      });
      checks++;
    };
    const effects = async subjects => {
      const rows = await prisma.email.findMany({where: {projectId: project.id, emailAccountId: account.id, sourceType: 'INBOUND'}, select: {id: true, subject: true}});
      eq(rows.map(row => row.subject).sort(), [...subjects].sort());
      const events = await prisma.event.findMany({where: {projectId: project.id, name: 'email.received'}, select: {emailId: true}});
      eq(events.map(event => event.emailId).sort(), rows.map(row => row.id).sort());
    };
    const old = await open();
    eq(old.next, 1n);
    eq(await append('retained'), 1n);
    eq(await append('initial'), 2n);
    workers.push(createImapReconcileWorker(), createInboundEmailWorker());
    await enqueue();
    await until('initial receipts processed', async () => (await receipts()).filter(row => row.status === 'PROCESSED').length === 2);
    await scan();
    await checkpoint(old.epoch, 2n);
    await effects(['retained', 'initial']);
    await Promise.all(workers.splice(0).map(worker => worker.close()));

    // Preserve one old-epoch pending receipt, then genuinely replace the mailbox.
    eq(await append('old-pending'), 3n);
    const [oldPending] = await accounts.reconcileImapFolder(project.id, account.id, folder);
    ok(oldPending);
    const stale = await sync();
    eq(stale.lastContiguousProcessedUid, 2n);
    eq((await mail.mailboxDelete(folder)).path, folder);
    // Dovecot may allocate Maildir UIDVALIDITY at one-second granularity.
    await delay(1100);
    ok((await mail.mailboxCreate(folder)).created);
    const replacement = await open();
    ok(replacement.epoch !== old.epoch, 'Dovecot must advertise a different UIDVALIDITY');
    eq(replacement.next, 1n);
    eq(await emails.processImapReceipt(oldPending), {state: 'DEFERRED'}, 'Old receipt must be rejected on the wire even before DB epoch changes');
    await scan();
    await checkpoint(replacement.epoch, 0n);
    eq(await emails.processImapReceipt(oldPending), {state: 'DEFERRED'});
    const next = await accounts.acquireImapLease(project.id, account.id, folder);
    ok(next.generation > stale.leaseGeneration);
    eq(await accounts.renewImapLease(project.id, account.id, folder, stale.leaseGeneration), null);
    eq(await accounts.releaseImapLease(project.id, account.id, folder, stale.leaseGeneration), false);
    eq(await accounts.recordImapScan({...target, generation: stale.leaseGeneration, uidValidity: old.epoch,
      fromUid: 3n, throughUid: 3n, uids: []}), null);
    const active = await sync();
    eq([active.uidValidity, active.lastContiguousProcessedUid, active.leaseGeneration], [replacement.epoch, 0n, next.generation]);
    eq(await accounts.releaseImapLease(project.id, account.id, folder, next.generation), true);
    console.log(`Wire UIDVALIDITY ${old.epoch} -> ${replacement.epoch}; checkpoint 2 -> 0; stale generation fenced`);

    eq(await append('retained'), 1n);
    eq(await append('retained', 'same ID, different content'), 2n);
    eq(await append('new'), 3n);
    child = fork(new URL(import.meta.url), ['--interrupted-reconcile', JSON.stringify({kind: 'folder', ...target})], {stdio: ['ignore', 'inherit', 'inherit', 'ipc']});
    childExit = once(child, 'exit');
    const messages = [];
    child.on('message', message => messages.push(message));
    await until('durable discovery gate', () => messages.includes('discovery-committed'));
    const discovered = (await receipts()).filter(row => row.uidValidity === replacement.epoch);
    eq(discovered.map(row => [row.uid, row.status, row.emailId]), [[1n, 'DISCOVERED', null], [2n, 'DISCOVERED', null], [3n, 'DISCOVERED', null]]);
    await checkpoint(replacement.epoch, 0n);
    const queueEmpty = async () => {
      for (const row of discovered) eq(await inboundEmailQueue.getJob(`imap-receipt-${row.id}`), undefined);
    };
    await queueEmpty();
    await effects(['retained', 'initial']);
    await writeFile('/control/stop-redis', 'discovery committed\n', {flag: 'wx'});
    await until('host confirmed Redis stopped', () => access('/control/redis-stopped').then(() => true, () => false));
    eq(await tcpError(), 'ECONNREFUSED');
    child.send('attempt');
    await until('real handoff entered while Redis down', () => messages.includes('real-handoff-started'));
    await delay(1000);
    eq(messages, ['discovery-committed', 'real-handoff-started']);
    eq(child.exitCode, null);
    eq((await receipts()).filter(row => row.uidValidity === replacement.epoch), discovered);
    await checkpoint(replacement.epoch, 0n);
    await effects(['retained', 'initial']);
    // Drop the suspended producer before Redis returns so offline buffering
    // cannot satisfy this test. The replacement reconcile must rediscover work.
    ok(child.kill('SIGKILL'));
    eq(await childExit, [null, 'SIGKILL']);
    await writeFile('/control/start-redis', 'interrupted producer gone\n', {flag: 'wx'});
    await until('host confirmed Redis restarted', () => access('/control/redis-started').then(() => true, () => false));
    await until('Redis producer ready again', async () => (await (await inboundEmailQueue.client).ping()) === 'PONG');
    await queueEmpty();
    workers.push(createImapReconcileWorker(), createInboundEmailWorker());
    await enqueue();
    await until('replacement receipts became terminal', async () => (await receipts()).filter(row => row.uidValidity === replacement.epoch && row.status !== 'DISCOVERED').length === 3);
    await scan();
    await checkpoint(replacement.epoch, 3n);
    const final = await receipts();
    const recovered = final.filter(row => row.uidValidity === replacement.epoch);
    eq(final.length, 6);
    eq(recovered.map(row => row.id), discovered.map(row => row.id));
    eq(recovered.map(row => [row.uid, row.status, row.errorCategory, row.providerMessageId]), [
      [1n, 'IGNORED', 'DUPLICATE_PRIOR_UID_EPOCH', id('retained')],
      [2n, 'PROCESSED', null, id('retained')], [3n, 'PROCESSED', null, id('new')],
    ]);
    eq(final.find(row => row.id === oldPending).status, 'DISCOVERED');
    for (const row of recovered) eq(await emails.processImapReceipt(row.id), {state: 'ALREADY_HANDLED'});
    await scan();
    await checkpoint(replacement.epoch, 3n);
    await effects(['retained', 'initial', 'same ID, different content', 'new']);
    console.log(`Redis interruption recovered all 3 durable receipts; checkpoint 0 -> 3; 4 unique inbound emails and 4 matching events; ${checks} assertions passed`);
  } finally {
    if (child?.exitCode === null && child.signalCode === null) { child.kill('SIGKILL'); await childExit; }
    mail.close();
    await Promise.all(workers.map(worker => worker.close()));
    if (project) await prisma.project.delete({where: {id: project.id}});
    if (user) await prisma.user.delete({where: {id: user.id}});
    await QueueService.closeAll();
    await prisma.$disconnect();
  }
}

try {
  if (process.argv[2] === '--interrupted-reconcile') await interruptedReconcile(JSON.parse(process.argv[3]));
  else await fixture();
  process.exit(0);
} catch (error) {
  console.error(error);
  process.exit(1);
}
