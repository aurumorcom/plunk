import assert from 'node:assert/strict';
import {spawn} from 'node:child_process';
import {once} from 'node:events';
import {setTimeout as delay} from 'node:timers/promises';
import {ImapFlow} from '/app/node_modules/imapflow/dist/cjs/imap-flow.js';
import {prisma} from '/app/apps/api/dist/database/prisma.js';
import {EmailAccountService} from '/app/apps/api/dist/services/EmailAccountService.js';
import {createImapReconcileWorker} from '/app/apps/api/dist/jobs/imap-reconcile-processor.js';
import {createInboundEmailWorker} from '/app/apps/api/dist/jobs/inbound-email-processor.js';
import {imapReconcileQueue, inboundEmailQueue, QueueService} from '/app/apps/api/dist/services/QueueService.js';

const host = 'mailbox.fixture.test';
const password = 'fixture-password';
const scheduler = 'fixture-imap-load';
const mailboxCount = 8;
const steadyLimit = 90000;
const recoveryLimit = 180000;
const mailboxes = [];
const workers = [];
const replicas = [];
let project;
let user;
let peakWaiting = 0;
let peakOpenReceipts = 0;
let deferredAttempts = 0;

function startReplica() {
  // Separate loopback namespaces are unnecessary: redirect only the fixture
  // health port per process, leaving the production entrypoint otherwise intact.
  const port = 18100 + replicas.length;
  const child = spawn(process.execPath, ['/fixture/replica.mjs', String(port)], {stdio: 'inherit'});
  const closed = once(child, 'exit');
  const replica = {child, closed, port};
  replicas.push(replica);
  return replica;
}

async function until(fn, limit, label) {
  const deadline = Date.now() + limit;
  while (Date.now() < deadline) {
    const value = await fn();
    if (value) return value;
    await delay(500);
  }
  throw new Error(`Timed out: ${label}`);
}

async function stop(replica, signal = 'SIGTERM') {
  if (replica.child.exitCode === null && replica.child.signalCode === null) replica.child.kill(signal);
  const [code, stoppedBy] = await replica.closed;
  if (signal === 'SIGTERM') assert.equal(code, 0);
  else assert.equal(stoppedBy, signal);
}

async function publish(batch, count) {
  const sent = new Map();
  await Promise.all(mailboxes.map(async ({mail, from}, box) => {
    for (let i = 0; i < count; i++) {
      const id = `<${batch}-${box}-${i}@fixture.test>`;
      sent.set(id, Date.now());
      await mail.append('INBOX', Buffer.from(`From: sender@fixture.test\r\nTo: ${from}\r\nMessage-ID: ${id}\r\nSubject: ${batch} ${i}\r\n\r\nSynthetic reply.\r\n`));
    }
  }));
  return sent;
}

async function measure(sent, limit) {
  const values = await until(async () => {
    const [rows, open, waiting] = await Promise.all([
      prisma.inboundMessageReceipt.findMany({where: {emailAccount: {projectId: project.id}, providerMessageId: {in: [...sent.keys()]}, status: 'PROCESSED'}, select: {providerMessageId: true, updatedAt: true}}),
      prisma.inboundMessageReceipt.count({where: {emailAccount: {projectId: project.id}, status: 'DISCOVERED'}}),
      inboundEmailQueue.getJobCounts('waiting', 'delayed', 'active'),
    ]);
    peakOpenReceipts = Math.max(peakOpenReceipts, open);
    peakWaiting = Math.max(peakWaiting, Object.values(waiting).reduce((sum, n) => sum + n, 0));
    if (rows.length !== sent.size) return null;
    assert.equal(new Set(rows.map(row => row.providerMessageId)).size, sent.size);
    return rows.map(row => row.updatedAt.getTime() - sent.get(row.providerMessageId)).sort((a, b) => a - b);
  }, limit, 'batch drain');
  const p95 = values[Math.ceil(values.length * 0.95) - 1];
  const max = values.at(-1);
  assert.ok(max <= limit, `Maximum latency ${max} exceeded ${limit}`);
  return {count: values.length, p95, max};
}

try {
  assert.equal(await prisma.project.count(), 0, 'Use a fresh dedicated test database');
  assert.equal(await imapReconcileQueue.getJobScheduler(scheduler), undefined, 'Use dedicated test Redis');
  const tag = Date.now();
  user = await prisma.user.create({data: {email: `operator-${tag}@fixture.test`, type: 'PASSWORD'}});
  project = await prisma.project.create({data: {name: 'IMAP capacity fixture', public: `public-${tag}`, secret: `secret-${tag}`}});
  await prisma.membership.create({data: {projectId: project.id, userId: user.id, role: 'OWNER'}});
  const domain = await prisma.domain.create({data: {projectId: project.id, domain: host, verified: true}});
  for (let i = 0; i < mailboxCount; i++) {
    const username = `capacity-${tag}-${i}`;
    const from = `${username}@${host}`;
    const mail = new ImapFlow({host, port: 993, secure: true, auth: {user: username, pass: password}, logger: false});
    mail.on('error', () => {});
    mailboxes.push({mail, from});
    await mail.connect();
    assert.ok(mail.capabilities.has('IDLE'));
    const account = await EmailAccountService.create(project.id, {userId: user.id, domainId: domain.id, from, imapPassword: password,
      imap: {host, port: 993, security: 'TLS', username, authMethod: 'PASSWORD', folders: ['INBOX']}});
    assert.equal((await EmailAccountService.probe(project.id, account.id, 'imap')).ok, true);
    await prisma.emailAccount.update({where: {id: account.id}, data: {status: 'ACTIVE'}});
  }
  const primary = startReplica();
  const secondary = startReplica();
  await Promise.all(replicas.map(({port}) => until(async () => {
    try { return (await fetch(`http://127.0.0.1:${port}/ready`)).ok; } catch { return false; }
  }, 20000, 'replica readiness')));
  const inbound = createInboundEmailWorker();
  inbound.on('failed', (_job, error) => { if (error.message === 'IMAP_RECEIPT_DEFERRED') deferredAttempts++; });
  workers.push(createImapReconcileWorker(), inbound);
  await imapReconcileQueue.upsertJobScheduler(scheduler, {every: 60000}, {name: 'sweep', data: {kind: 'sweep'}});
  const steady = [];
  for (let wave = 0; wave < 3; wave++) steady.push(await measure(await publish(`steady-${wave}`, 1), steadyLimit));
  const activeLeases = () => prisma.emailAccountSyncState.count({where: {emailAccount: {projectId: project.id}, leaseExpiresAt: {gt: new Date()}}});
  await until(activeLeases, 65000, 'active lease before replica loss');
  await stop(primary, 'SIGKILL');
  const burst = await measure(await publish('recovery', 3), recoveryLimit);
  const replacement = startReplica();
  await until(async () => {
    try { return (await fetch(`http://127.0.0.1:${replacement.port}/ready`)).ok; } catch { return false; }
  }, 20000, 'replacement readiness');
  const resumed = await measure(await publish('replacement', 1), steadyLimit);
  assert.equal(await prisma.event.count({where: {projectId: project.id, name: 'email.received'}}), 56);
  assert.equal(await prisma.inboundMessageReceipt.count({where: {emailAccount: {projectId: project.id}, status: 'DISCOVERED'}}), 0);
  const shutdownStart = Date.now();
  await Promise.all([stop(secondary), stop(replacement)]);
  const shutdownMs = Date.now() - shutdownStart;
  assert.ok(shutdownMs <= 35000);
  console.log(JSON.stringify({mailboxCount, replicas: 2, steady, burst, resumed, peakWaiting, peakOpenReceipts, deferredAttempts, shutdownMs, events: 56}));
} finally {
  for (const {mail} of mailboxes) mail.close();
  await Promise.allSettled(replicas.map(replica => stop(replica, 'SIGKILL')));
  await imapReconcileQueue.removeJobScheduler(scheduler);
  await Promise.all(workers.map(worker => worker.close()));
  if (project) await prisma.project.delete({where: {id: project.id}});
  if (user) await prisma.user.delete({where: {id: user.id}});
  await QueueService.closeAll();
  await prisma.$disconnect();
}
process.exit(0);
