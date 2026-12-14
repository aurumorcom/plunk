import assert from 'node:assert/strict';
import {createHmac, randomUUID} from 'node:crypto';
import {readFileSync} from 'node:fs';
import {performance} from 'node:perf_hooks';
import {setTimeout as delay} from 'node:timers/promises';
import {Server} from '/app/node_modules/@overnightjs/core/lib/index.js';
import express from '/app/node_modules/express/index.js';
import {ImapFlow} from '/app/node_modules/imapflow/dist/cjs/imap-flow.js';
import {SMTPServer} from '/app/node_modules/smtp-server/lib/smtp-server.js';
import {AgentCallbacks} from '/app/apps/api/dist/controllers/Agents.js';
import {prisma} from '/app/apps/api/dist/database/prisma.js';
import {redis} from '/app/apps/api/dist/database/redis.js';
import {createEmailWorker, processEmailJob} from '/app/apps/api/dist/jobs/email-processor.js';
import {requeueOverdueScheduledEmails} from '/app/apps/api/dist/jobs/scheduled-email-sweep-processor.js';
import {AgentService} from '/app/apps/api/dist/services/AgentService.js';
import {CampaignService as campaigns} from '/app/apps/api/dist/services/CampaignService.js';
import {EmailAccountService as accounts} from '/app/apps/api/dist/services/EmailAccountService.js';
import {EmailService} from '/app/apps/api/dist/services/EmailService.js';
import {campaignQueue, emailQueue, QueueService} from '/app/apps/api/dist/services/QueueService.js';
import {ses} from '/app/apps/api/dist/services/SESService.js';
import {WorkflowExecutionService as executions} from '/app/apps/api/dist/services/WorkflowExecutionService.js';
import {WorkflowService} from '/app/apps/api/dist/services/WorkflowService.js';

const smtpHost = 'smtp.fixture.test';
const imapHost = 'mailbox.fixture.test';
const password = 'fixture-password';
const recipient = name => `${name}@recipient.fixture.test`;
const epoch = new Date(0);
const wire = [];
const sesCalls = [];
let token;
let invocationCount = 0;
let agentServer;
let worker;

// Neither non-SMTP dependency can make a provider call. Only Agent return and SES
// selection are under test at these boundaries; account SMTP/IMAP are not mocked.
AgentService.postInvocation = async (agent, input) => {
  assert.equal(agent.url, 'https://agent.fixture.test');
  invocationCount++;
  token = input.token;
  return 'ACCEPTED';
};
ses.sendRawEmail = async () => {
  sesCalls.push(true);
  return {MessageId: `fixture-ses-${sesCalls.length}`};
};

const sink = new SMTPServer({
  secure: true,
  key: readFileSync('/tls/smtp.key'),
  cert: readFileSync('/tls/smtp.crt'),
  authMethods: ['PLAIN'],
  onAuth(auth, _session, done) {
    if (auth.password !== password || !['a', 'b', 'cold', 'control'].some(name => auth.username === `${name}@${smtpHost}`)) {
      return done(new Error('Fixture authentication failed'));
    }
    done(null, {user: auth.username});
  },
  onMailFrom(address, session, done) {
    done(address.address === session.user ? null : new Error('Unexpected envelope sender'));
  },
  onRcptTo(address, _session, done) {
    done(/^[a-z0-9-]+@recipient\.fixture\.test$/.test(address.address) ? null : new Error('Nonfixture recipient'));
  },
  onData(stream, session, done) {
    const chunks = [];
    stream.on('data', chunk => chunks.push(chunk));
    stream.once('error', done);
    stream.once('end', () => {
      wire.push({from: session.envelope.mailFrom.address, to: session.envelope.rcptTo.map(row => row.address),
        data: Buffer.concat(chunks).toString()});
      done(null, `queued as source-fixture-${wire.length}`);
    });
  },
  size: 64 * 1024,
});

async function eventually(check, label, timeout = 10000) {
  const end = performance.now() + timeout;
  do {
    if (await check()) return;
    await delay(50);
  } while (performance.now() < end);
  assert.fail(`Timed out: ${label}`);
}

async function tenant(name) {
  const user = await prisma.user.create({data: {email: `${name}@fixture.test`, type: 'PASSWORD'}});
  const project = await prisma.project.create({data: {name, public: `fixture-public-${name}`, secret: `fixture-secret-${name}`}});
  const projectId = project.id;
  await prisma.membership.create({data: {userId: user.id, projectId, role: 'OWNER'}});
  const domain = await prisma.domain.create({data: {projectId, domain: smtpHost, verified: true}});
  return {projectId, user, domain,
    contact: (name, subscribed = true, id) => prisma.contact.create({data: {id, projectId, email: recipient(name), subscribed}})};
}

async function sender(f, name, dailyLimit, inbound = false) {
  const from = `${name}@${smtpHost}`;
  const account = await accounts.create(f.projectId, {userId: f.user.id, domainId: f.domain.id, from, fromName: name, dailyLimit,
    smtp: {host: smtpHost, port: 465, security: 'TLS', username: from, authMethod: 'PASSWORD'}, smtpPassword: password,
    ...(inbound ? {imap: {host: imapHost, port: 993, security: 'TLS', username: name, authMethod: 'PASSWORD', folders: ['INBOX']},
      imapPassword: password} : {})});
  assert.equal((await accounts.probe(f.projectId, account.id, 'smtp')).ok, true);
  if (inbound) assert.equal((await accounts.probe(f.projectId, account.id, 'imap')).ok, true);
  if (!inbound) await accounts.update(f.projectId, account.id, {inboundEnabled: false});
  await accounts.update(f.projectId, account.id, {status: 'ACTIVE'});
  await accounts.authorizeSmtpSender(f.projectId, account.id, f.user.id);
  return account;
}

async function campaign(f, senders, agent) {
  const template = {subject: 'Static fixture subject', body: '<p>Static fixture body</p>'};
  const row = await prisma.campaign.create({data: {projectId: f.projectId, name: 'Synthetic broadcast', from: 'unused@smtp.fixture.test', ...template}});
  const id = row.id;
  await campaigns.configureBroadcast(f.projectId, id, {version: 1,
    sender: senders.length === 1 ? {mode: 'FIXED', emailAccountId: senders[0].id} : {mode: 'ROTATE', emailAccountIds: senders.map(a => a.id)},
    content: agent ? {mode: 'AGENT', agentId: agent.id, fallback: 'PAUSE'} : {mode: 'STATIC'}});
  return {id,
    start: () => campaigns.send(f.projectId, id),
    run: () => campaigns.advanceBroadcast(f.projectId, id),
    due: () => prisma.campaign.update({where: {id}, data: {accountBroadcastNextAt: epoch}}),
    load: () => campaigns.get(f.projectId, id),
    rows: () => prisma.email.findMany({where: {campaignId: id}, include: {contact: true}}),
    control: action => campaigns.controlBroadcast(f.projectId, id, action, f.user.id)};
}

async function cadence(f, account, contact) {
  const template = await prisma.template.create({data: {projectId: f.projectId, name: 'Cold wire', type: 'COLD',
    subject: 'Cold fixture touch', body: '<p>Cold fixture body</p>', from: 'unused@smtp.fixture.test'}});
  const w = await prisma.workflow.create({data: {projectId: f.projectId, name: 'Cold wire', enabled: true,
    triggerType: 'EVENT', triggerConfig: {eventName: 'fixture.entry'}}});
  const config = {version: 1, content: {mode: 'TEMPLATE', templateId: template.id}, sender: {mode: 'FIXED', emailAccountId: account.id},
    delivery: {mode: 'COLD', timezoneKey: 'timezone', fallbackTimezone: 'UTC', weekdays: [1, 2, 3, 4, 5, 6, 7],
      startMinute: 0, endMinute: 1440, thread: 'REPLY', stopOnHumanReply: true, minimumGapMinutes: 0}};
  const step = (type, name, config) => WorkflowService.addStep(f.projectId, w.id, {type, name, config, position: {x: 0, y: 0}});
  const first = await step('SEND_EMAIL', 'Touch one', config);
  await step('DELAY', 'Pace', {amount: 1, unit: 'hours'});
  const second = await step('SEND_EMAIL', 'Touch two', config);
  const run = await prisma.workflowExecution.create({data: {workflowId: w.id, contactId: contact.id, currentStepId: first.id}});
  return {run, second, start: () => executions.processStepExecution(run.id, first.id),
    rows: () => prisma.email.findMany({where: {workflowExecutionId: run.id}, orderBy: {createdAt: 'asc'}}),
    load: () => prisma.workflowExecution.findUniqueOrThrow({where: {id: run.id}}),
    due: () => prisma.workflowExecution.update({where: {id: run.id}, data: {coldNextActionAt: epoch}}),
    pause: paused => WorkflowService.setPaused(f.projectId, w.id, run.id, paused, f.user.id)};
}

async function callback(generation, payload) {
  const raw = JSON.stringify({version: 1, success: true, type: 'completed', idempotencyKey: generation.invocationKey, ...payload});
  const timestamp = String(Math.floor(Date.now() / 1000));
  const signature = createHmac('sha256', token).update(`${timestamp}.${raw}`).digest('hex');
  const response = await fetch(`http://127.0.0.1:${agentServer.address().port}/callbacks/agents`, {method: 'POST', body: raw,
    headers: {'Content-Type': 'application/json', Authorization: `Bearer ${token}`, 'x-plunk-timestamp': timestamp, 'x-plunk-signature': signature}});
  return {status: response.status, result: await response.json()};
}

async function legacy(f, sourceType) {
  const contact = await prisma.contact.findFirstOrThrow({where: {projectId: f.projectId}});
  const parent = sourceType === 'CAMPAIGN' ? await prisma.campaign.create({data: {projectId: f.projectId, name: 'Legacy',
    status: 'SENDING', from: 'legacy@smtp.fixture.test', subject: 'Legacy', body: 'Legacy'}}) : null;
  const row = await prisma.email.create({data: {projectId: f.projectId, contactId: contact.id, campaignId: parent?.id,
    sourceType, from: 'legacy@smtp.fixture.test', subject: 'Legacy fixture', body: 'Legacy fixture'}});
  const before = sesCalls.length;
  await processEmailJob(row.id);
  assert.equal(sesCalls.length, before + 1);
  const sent = await prisma.email.findUniqueOrThrow({where: {id: row.id}});
  assert.equal(sent.status, 'SENT');
  assert.equal(sent.requiresAccountSmtp, false);
}

function assertAccepted(row, account, destination, subject) {
  assert.equal(row.status, 'SENT');
  assert.equal(row.smtpOutcome, 'ACCEPTED_BY_SMTP');
  assert.equal(row.deliveredAt, null);
  assert.equal(row.smtpAttemptCount, 1);
  assert.equal(row.emailAccountId, account.id);
  assert.equal(row.from, account.from);
  const matches = wire.filter(message => message.data.split(/\r?\n/).includes(`Message-ID: ${row.rfcMessageId}`));
  assert.equal(matches.length, 1);
  assert.equal(matches[0].from, account.from);
  assert.deepEqual(matches[0].to, [destination]);
  assert.ok(matches[0].data.includes(`Subject: ${subject}`));
  assert.ok(matches[0].data.includes(`From: ${account.fromName} <${account.from}>`));
  return matches[0];
}

async function reply(f, account, original, contact, stopped) {
  const client = new ImapFlow({host: imapHost, port: 993, secure: true, logger: false, auth: {user: account.from.split('@')[0], pass: password}});
  client.on('error', () => {});
  try {
    await client.connect();
    assert.ok(await client.append('INBOX', Buffer.from([`From: ${contact.email}`, `To: ${account.from}`, 'Subject: Re: Wire fixture',
      'Message-ID: <' + randomUUID() + '@recipient.fixture.test>', `In-Reply-To: ${original.rfcMessageId}`, '', 'Synthetic human reply', ''].join('\r\n'))));
  } finally {
    client.close();
  }
  const appended = performance.now();
  const receipts = await accounts.reconcileImapFolder(f.projectId, account.id, 'INBOX');
  assert.equal(receipts.length, 1);
  assert.deepEqual(await EmailService.processImapReceipt(receipts[0]), {state: 'PROCESSED', stopped});
  const elapsed = Math.round(performance.now() - appended);
  assert.ok(elapsed <= 90000);
  assert.deepEqual(await EmailService.processImapReceipt(receipts[0]), {state: 'ALREADY_HANDLED'});
  const events = await prisma.event.findMany({where: {projectId: f.projectId, name: 'email.received'}});
  assert.equal(events.length, 1);
  assert.equal(events[0].data.originalEmailId, original.id);
  assert.equal(events[0].data.stopped, stopped);
  return elapsed;
}

try {
  assert.equal(await (await emailQueue.client).ping(), 'PONG');
  await new Promise((resolve, reject) => { sink.once('error', reject); sink.listen(465, '127.0.0.1', resolve); });
  const api = new Server();
  api.app.use(express.json({verify: (req, _res, body) => { req.rawBody = body; }}));
  api.addControllers([new AgentCallbacks()]);
  api.app.use((err, _req, res, _next) => res.status(err.code || 500).json({error: err.message}));
  agentServer = await new Promise(resolve => { const server = api.app.listen(0, '127.0.0.1', () => resolve(server)); });

  // Exercise a broadcast before creating a cold workflow.
  const f = await tenant('broadcast');
  const a = await sender(f, 'a', 2, true);
  const b = await sender(f, 'b', 2);
  const [one, two, late, bounced, unsubscribed] = await Promise.all(['one', 'two', 'late', 'bounced', 'unsubscribed']
    .map(name => f.contact(name, name !== 'unsubscribed', name === 'late' ? 'ffffffff-ffff-4fff-bfff-ffffffffffff' : undefined)));
  await prisma.email.create({data: {projectId: f.projectId, contactId: bounced.id, from: a.from, subject: 'Historical bounce',
    body: 'Historical bounce', sourceType: 'TRANSACTIONAL', bouncedAt: new Date()}});
  const agent = await prisma.agent.create({data: {projectId: f.projectId, name: 'Synthetic generator', url: 'https://agent.fixture.test', timeoutSeconds: 60}});
  const c = await campaign(f, [a, b], agent);
  await c.start();
  assert.ok((await campaignQueue.getJobs(['waiting', 'prioritized'])).some(job => job.data.campaignId === c.id));
  const foreign = await tenant('foreign');
  await foreign.contact('foreign');
  await assert.rejects(campaigns.configureBroadcast(foreign.projectId, c.id, {version: 1,
    sender: {mode: 'FIXED', emailAccountId: a.id}, content: {mode: 'STATIC'}}), /not found/i);
  const preflight = await campaigns.broadcastStatus(f.projectId, c.id, true);
  assert.equal(preflight.ready, false);
  assert.equal(preflight.generationNeeded, true);
  assert.equal(preflight.agentReady, true);
  assert.deepEqual(preflight.senders.map(sender => [sender.remaining, sender.reason]), [[2, null], [2, null]]);
  await c.due();
  await Promise.all([c.run(), c.run()]);
  const generation = await prisma.campaignGeneration.findUniqueOrThrow({where: {campaignId: c.id}});
  assert.equal(generation.outcome, 'PENDING');
  assert.equal(invocationCount, 1);
  assert.equal((await c.rows()).length, 0);
  const payload = {eventId: randomUUID(), data: {subject: 'Shared fixture subject', body: '<p>Committed fixture copy</p>'}};
  const callbacks = await Promise.all([callback(generation, payload), callback(generation, payload)]);
  assert.deepEqual(callbacks.map(c => c.status), [200, 200]);
  assert.equal(callbacks.filter(c => c.result.duplicate).length, 1);
  assert.equal((await callback(generation, {...payload, eventId: randomUUID()})).status, 409);
  const committed = await prisma.campaignGeneration.findUniqueOrThrow({where: {campaignId: c.id}});
  assert.equal(committed.outcome, 'GENERATED');
  assert.equal(committed.eventId, payload.eventId);
  assert.equal((await campaigns.broadcastStatus(f.projectId, c.id, true)).ready, true);
  assert.equal((await c.rows()).length, 0);
  assert.equal(wire.length, 0);
  await prisma.project.update({where: {id: f.projectId}, data: {disabled: true}});
  await c.run();
  assert.equal((await c.load()).accountBroadcastReason, 'PROJECT_DISABLED');
  assert.equal((await c.rows()).length, 0);
  await prisma.project.update({where: {id: f.projectId}, data: {disabled: false}});
  await c.due();
  await c.run();
  const staged = await c.rows();
  const fanout = await c.load();
  assert.deepEqual(new Set(staged.map(row => row.contactId)), new Set([one.id, two.id, late.id]),
    `fan-out staged ${staged.map(row => row.contact.email).join(',')}; reason=${fanout.accountBroadcastReason}; skipped=${fanout.accountBroadcastSkipped}`);
  assert.equal(fanout.accountBroadcastSkipped, 1); // Unsubscribed is excluded by the audience query, not counted as a skip.
  assert.equal(staged.length, 3);
  for (const row of staged) {
    assert.equal(row.subject, committed.subject);
    assert.equal(row.body, committed.body);
    assert.ok(await emailQueue.getJob(`account-broadcast-email-${row.id}`));
  }
  // Lose one actual Redis handoff, then recover its persisted row with the sweep.
  await (await emailQueue.getJob(`account-broadcast-email-${staged[0].id}`)).remove();
  assert.equal(await emailQueue.getJob(`account-broadcast-email-${staged[0].id}`), undefined);
  assert.ok(await requeueOverdueScheduledEmails({scope: 'account', graceMs: -1000}) >= 1);
  assert.ok(await emailQueue.getJob(`account-broadcast-email-${staged[0].id}`));
  const lateRow = staged.find(row => row.contactId === late.id);
  await prisma.contact.update({where: {id: late.id}, data: {subscribed: false}});
  await c.control('pause');
  await processEmailJob(staged[0].id);
  assert.equal(wire.length, 0);
  await c.control('resume');
  await prisma.project.update({where: {id: f.projectId}, data: {disabled: true}});
  await processEmailJob(staged[0].id);
  assert.equal((await prisma.email.findUniqueOrThrow({where: {id: staged[0].id}})).error, 'PROJECT_DISABLED');
  assert.equal(wire.length, 0);
  await prisma.project.update({where: {id: f.projectId}, data: {disabled: false}});
  // Workflow off during the complete broadcast wire fan-out.
  worker = await createEmailWorker();
  await eventually(async () => (await c.rows()).filter(row => ['SENT', 'FAILED', 'CANCELLED'].includes(row.status)).length === 3, 'broadcast drain');
  await worker.close();
  worker = null;
  const sent = (await c.rows()).filter(row => row.status === 'SENT');
  assert.equal(sent.length, 2);
  assert.deepEqual(new Set(sent.map(row => row.campaignSenderAccountId)), new Set([a.id, b.id]));
  assert.equal(wire.length, 2);
  for (const row of sent) {
    const selected = [a, b].find(account => account.id === row.campaignSenderAccountId);
    assert.ok(selected);
    const message = assertAccepted(row, selected, row.contact.email, committed.subject);
    assert.ok(message.data.includes('Committed fixture copy'));
    assert.ok(message.data.includes('List-Unsubscribe-Post: List-Unsubscribe=One-Click'));
    assert.equal(row.campaignSenderAccountId, staged.find(s => s.id === row.id).campaignSenderAccountId);
  }
  const suppressed = (await c.rows()).find(row => row.id === lateRow.id);
  assert.equal(suppressed.error, 'RECIPIENT_INELIGIBLE');
  assert.equal(suppressed.smtpSubmissionStartedAt, null);
  assert.ok(!wire.some(message => message.to.includes(late.email)));
  await c.due();
  await c.run();
  for (const row of staged) await Promise.all([processEmailJob(row.id), processEmailJob(row.id)]);
  assert.equal((await c.rows()).length, 3);
  assert.equal(wire.length, 2);
  const done = await c.load();
  assert.deepEqual([done.status, done.totalRecipients, done.sentCount, done.deliveredCount], ['SENT', 3, 2, 0]);
  assert.equal(sesCalls.length, 0);
  const inboundBroadcast = sent.find(row => row.emailAccountId === a.id);
  const broadcastReplyMs = await reply(f, a, inboundBroadcast, inboundBroadcast.contact, false);
  console.log(JSON.stringify({gate: 'broadcast', generationRows: 1, agentInvocations: invocationCount, callbackAcks: 2, callbackDuplicates: 1,
    conflictingAgentCallbacks: 1, staged: 3, fanoutSuppressed: 2, dispatchSuppressed: 1, disabledProjectSubmissions: 0, smtpAccepted: 2,
    delivered: 0, replaySubmissions: 0, lostRedisJobsRecovered: 1, inboundEvents: 1, replyMs: broadcastReplyMs}));

  // Pause this broadcast without affecting other work.
  const ctl = await tenant('controls');
  const control = await sender(ctl, 'control', 3);
  await ctl.contact('control');
  const held = await campaign(ctl, [control]);
  await held.start();
  await held.run();
  const [heldRow] = await held.rows();
  assert.ok(heldRow);
  await held.control('pause');
  await processEmailJob(heldRow.id);
  assert.equal((await held.rows())[0].smtpSubmissionStartedAt, null);
  assert.equal(wire.length, 2);
  assert.equal(sesCalls.length, 0);
  await legacy(ctl, 'CAMPAIGN');

  const g = await tenant('workflow');
  const cold = await sender(g, 'cold', 4, true);
  const lead = await g.contact('lead');
  const path = await cadence(g, cold, lead);
  const processDueTouch = async () => {
    const run = await path.load();
    if (!['WAITING', 'RUNNING'].includes(run.status) || run.coldPausedAt || !run.currentStepId ||
      !run.coldNextActionAt || run.coldNextActionAt > new Date()) return 0;
    await executions.processStepExecution(run.id, run.currentStepId);
    return 1;
  };
  await path.start();
  const [touch] = await path.rows();
  assert.ok(touch);
  const jobId = `cold-email-${touch.id}-${touch.scheduledFor.getTime()}`;
  const job = await emailQueue.getJob(jobId);
  assert.ok(job);
  await job.remove();
  assert.equal(await emailQueue.getJob(jobId), undefined);
  assert.ok((await path.load()).coldNextActionAt > touch.scheduledFor);
  await path.due(); // Advance the persisted polling wake-up, not the SMTP schedule.
  assert.equal(await processDueTouch(), 1);
  const queuedRefresh = await emailQueue.getJobs(['waiting', 'prioritized', 'delayed']);
  assert.ok(queuedRefresh.some(item => item.data.emailId === touch.id));
  worker = await createEmailWorker();
  await eventually(async () => (await path.rows())[0].status === 'SENT', 'workflow first touch');
  await worker.close();
  worker = null;
  await processEmailJob(touch.id);
  const [accepted] = await path.rows();
  assertAccepted(accepted, cold, lead.email, 'Cold fixture touch');
  assert.equal(wire.length, 3);
  assert.equal((await held.rows())[0].smtpSubmissionStartedAt, null);
  await path.due();
  assert.equal(await processDueTouch(), 1);
  const waiting = await path.load();
  assert.equal(waiting.currentStepId, path.second.id);
  assert.equal(waiting.coldDeferReason, 'CADENCE_DELAY');
  assert.ok(waiting.coldNextActionAt.getTime() - Date.now() > 3500000);
  assert.equal(await processDueTouch(), 0);
  assert.equal((await path.rows()).length, 1);
  // Advance only the disposable persisted timer; the scheduler is not wall-clock accelerated.
  await path.due();
  await processDueTouch();
  const [, next] = await path.rows();
  assert.equal(next.emailAccountId, cold.id);
  const workflowReplyMs = await reply(g, cold, accepted, lead, true);
  await Promise.all([processEmailJob(next.id), processEmailJob(next.id), processDueTouch()]);
  assert.equal((await path.load()).exitReason, 'HUMAN_REPLY');
  const [, stopped] = await path.rows();
  assert.equal(stopped.status, 'CANCELLED');
  assert.equal(stopped.smtpAttemptCount, 0);
  assert.equal(wire.length, 3);

  const rollback = await cadence(g, cold, await g.contact('rollback'));
  await rollback.start();
  const [rollbackRow] = await rollback.rows();
  await rollback.pause(true);
  await processEmailJob(rollbackRow.id);
  assert.equal(wire.length, 3);
  await processEmailJob(rollbackRow.id);
  assert.equal((await rollback.rows())[0].smtpSubmissionStartedAt, null);
  assert.equal(wire.length, 3);
  await legacy(g, 'WORKFLOW');
  await held.control('resume');
  await processEmailJob(heldRow.id);
  assertAccepted((await held.rows())[0], control, recipient('control'), 'Static fixture subject');
  await processEmailJob(rollbackRow.id);
  assert.equal((await rollback.rows())[0].smtpSubmissionStartedAt, null);
  assert.equal(wire.length, 4);
  assert.equal(sesCalls.length, 2);
  console.log(JSON.stringify({gate: 'workflow-and-independent-pause', smtpAcceptedTouches: 1, deliveredTouches: 0,
    lostRedisJobsRecovered: 1, cadenceDelaySeconds: 3600, inboundEvents: 1, replyMs: workflowReplyMs, postStopSubmissions: 0,
    pausedScopeSubmissions: {broadcast: 0, workflow: 0}, oppositeSourcePositiveControls: {workflow: 1, broadcast: 1},
    legacySesBoundaryCalls: sesCalls.length, totalSmtpData: wire.length}));
} finally {
  if (worker) await worker.close();
  if (agentServer) await new Promise(resolve => agentServer.close(resolve));
  await new Promise(resolve => sink.close(resolve));
  await QueueService.closeAll();
  await redis.quit();
  await prisma.$disconnect();
}
