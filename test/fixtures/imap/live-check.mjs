import assert from 'node:assert/strict';
import {execFile} from 'node:child_process';
import {promisify} from 'node:util';
import {setTimeout as delay} from 'node:timers/promises';
import {ImapFlow} from '/app/node_modules/imapflow/dist/cjs/imap-flow.js';
import {prisma} from '/app/apps/api/dist/database/prisma.js';
import {EmailAccountService as accounts} from '/app/apps/api/dist/services/EmailAccountService.js';
import {observeAndReconcile} from '/app/apps/api/dist/jobs/imap-connector.js';
import {createImapReconcileWorker, enqueueImapFolder} from '/app/apps/api/dist/jobs/imap-reconcile-processor.js';
import {createInboundEmailWorker} from '/app/apps/api/dist/jobs/inbound-email-processor.js';
import {imapReconcileQueue, QueueService} from '/app/apps/api/dist/services/QueueService.js';

const pollingOnly = process.argv.includes('--polling-only');
const schedulerId = 'fixture-imap-polling-sweep';
const host = 'mailbox.fixture.test';
const imap = {host, port: 993, security: 'TLS', username: 'fixture', authMethod: 'PASSWORD', folders: ['INBOX']};
const mail = new ImapFlow({host, port: 993, secure: true, auth: {user: imap.username, pass: 'fixture-password'}, logger: false});
mail.on('error', () => {});
const workers = [];
let project;
let user;
const controller = new AbortController();
const run = promisify(execFile);

async function until(fn, timeoutMs = 20000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const result = await fn();
    if (result) return result;
    await delay(250);
  }
  throw new Error('Fixture condition timed out');
}

try {
  const tag = Date.now();
  user = await prisma.user.create({data: {email: `operator-${tag}@fixture.test`, type: 'PASSWORD'}});
  project = await prisma.project.create({data: {name: `IMAP fixture ${tag}`, public: `fixture-public-${tag}`, secret: `fixture-secret-${tag}`}});
  await prisma.membership.create({data: {projectId: project.id, userId: user.id, role: 'OWNER'}});
  const domain = await prisma.domain.create({data: {projectId: project.id, domain: host, verified: true}});
  const from = `fixture-${tag}@${host}`;
  const account = await accounts.create(project.id, {userId: user.id, domainId: domain.id, from, imap, imapPassword: 'fixture-password'});
  assert.equal((await accounts.probe(project.id, account.id, 'imap')).ok, true);
  // The fixture exercises inbound only; no SMTP identity is configured or enabled.
  await prisma.emailAccount.update({where: {id: account.id}, data: {status: 'ACTIVE'}});
  const target = {projectId: project.id, accountId: account.id, folder: 'INBOX'};
  const lease = () => prisma.emailAccountSyncState.findUnique({where: {emailAccountId_folder: {emailAccountId: account.id, folder: 'INBOX'}}});
  const processed = () => prisma.inboundMessageReceipt.count({where: {emailAccountId: account.id, status: 'PROCESSED'}});
  const append = n => mail.append('INBOX', Buffer.from(`From: sender@fixture.test\r\nTo: ${from}\r\nSubject: Fixture ${n}\r\nMessage-ID: <${tag}-${n}@fixture.test>\r\n\r\nSynthetic mailbox message.\r\n`));
  await mail.connect();
  assert.equal(mail.capabilities.has('IDLE'), !pollingOnly, 'Mailbox capabilities must match the scenario');
  if (pollingOnly) {
    const observationStart = Date.now();
    assert.equal(await accounts.observeImapFolder(project.id, account.id, 'INBOX', controller.signal), true);
    assert.ok(Date.now() - observationStart < 8000, 'Without IDLE, release the lease promptly');
    workers.push(createImapReconcileWorker(), createInboundEmailWorker());
    // Match the application cadence. After an empty sweep completes, only a
    // subsequent repeatable job may discover the newly appended message.
    await imapReconcileQueue.upsertJobScheduler(schedulerId, {every: 60000}, {name: 'sweep-accounts', data: {kind: 'sweep'}});
    const initialScan = await until(async () => {
      const state = await lease();
      return state?.leaseGeneration > 1 && !state.leaseExpiresAt && state;
    }, 70000);
    const start = Date.now();
    await append(0);
    await until(async () => (await processed()) === 1, 70000);
    const latency = Date.now() - start;
    const processedGeneration = (await lease()).leaseGeneration;
    assert.ok(processedGeneration > initialScan.leaseGeneration);
    await until(async () => {
      const state = await lease();
      return state?.leaseGeneration > processedGeneration && !state.leaseExpiresAt;
    }, 70000);
    assert.equal(await processed(), 1);
    assert.equal(await prisma.event.count({where: {projectId: project.id, name: 'email.received'}}), 1);
    console.log(`Polling without IDLE passed: ${latency} ms to process; no duplicate on the next poll`);
  } else {
  await append(0);
  workers.push(createImapReconcileWorker(), createInboundEmailWorker());
  await enqueueImapFolder(project.id, account.id, 'INBOX');
  await until(async () => (await processed()) === 1);
  console.log('Startup catch-up passed');

  for (let n = 1; n <= 3; n++) {
    const generation = (await lease()).leaseGeneration;
    const observing = observeAndReconcile(target, controller.signal);
    await until(async () => { const s = await lease(); return s.leaseGeneration > generation && s.leaseExpiresAt; });
    await delay(500);
    const start = Date.now();
    await append(n);
    assert.equal(await observing, true);
    assert.ok(Date.now() - start < 8000, 'Expected an IDLE notification before the observation deadline');
    await until(async () => (await processed()) === n + 1);
  }
  console.log('Repeated live IDLE handoff passed');

  const before = (await lease()).leaseGeneration;
  const first = run(process.execPath, ['--input-type=module', '-e', `
    import {EmailAccountService as accounts} from '/app/apps/api/dist/services/EmailAccountService.js';
    import {prisma} from '/app/apps/api/dist/database/prisma.js';
    const [projectId, accountId] = process.argv.slice(1);
    try { await accounts.observeImapFolder(projectId, accountId, 'INBOX', new AbortController().signal); }
    finally { await prisma.$disconnect(); }
  `, project.id, account.id], {timeout: 35000});
  const old = await until(async () => { const s = await lease(); return s.leaseGeneration > before && s.leaseExpiresAt && s; });
  assert.equal(await accounts.observeImapFolder(project.id, account.id, 'INBOX', controller.signal), false);
  await prisma.emailAccountSyncState.update({where: {id: old.id}, data: {leaseExpiresAt: new Date(0)}});
  const next = await accounts.acquireImapLease(project.id, account.id, 'INBOX');
  assert.ok(next.generation > old.leaseGeneration);
  assert.equal(await accounts.renewImapLease(project.id, account.id, 'INBOX', old.leaseGeneration), null);
  assert.equal(await accounts.releaseImapLease(project.id, account.id, 'INBOX', old.leaseGeneration), false);
  const staleUid = old.lastContiguousProcessedUid + 1n;
  assert.equal(await accounts.recordImapScan({...target, generation: old.leaseGeneration,
    uidValidity: old.uidValidity, fromUid: staleUid, throughUid: staleUid, uids: []}), null);
  await first;
  assert.equal((await lease()).leaseGeneration, next.generation);
  await accounts.releaseImapLease(project.id, account.id, 'INBOX', next.generation);
  await append(4);
  await enqueueImapFolder(project.id, account.id, 'INBOX');
  await until(async () => (await processed()) === 5);
  assert.equal(await prisma.event.count({where: {projectId: project.id, name: 'email.received'}}), 5);
  console.log('Expired-generation takeover and catch-up passed');
  }
} finally {
  controller.abort();
  if (pollingOnly) await imapReconcileQueue.removeJobScheduler(schedulerId);
  mail.close();
  await Promise.all(workers.map(worker => worker.close()));
  if (project) await prisma.project.delete({where: {id: project.id}});
  if (user) await prisma.user.delete({where: {id: user.id}});
  await QueueService.closeAll();
  await prisma.$disconnect();
}
// Shared application imports may keep additional Redis clients open.
process.exit(0);
