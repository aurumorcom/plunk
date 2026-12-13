import {beforeEach, describe, expect, it, vi} from 'vitest';
import nodemailer from 'nodemailer';
import {WorkflowExecutionService} from '../../services/WorkflowExecutionService.js';

import {factories, getPrismaClient} from '../../../../../test/helpers';
import {processImapReconcileJob} from '../../jobs/imap-reconcile-processor.js';
import {processInboundEmailJob} from '../../jobs/inbound-email-processor.js';
import {processEmailJob} from '../../jobs/email-processor.js';
import {observeAndReconcile} from '../../jobs/imap-listener.js';
import {EmailAccountService} from '../../services/EmailAccountService.js';
import {EmailService} from '../../services/EmailService.js';
import {imapReconcileQueue, inboundEmailQueue} from '../../services/QueueService.js';

vi.mock('../../app/constants.js', async importOriginal => ({
  ...await importOriginal<typeof import('../../app/constants.js')>(), EMAIL_ACCOUNT_ENCRYPTION_KEY: 'ab'.repeat(32),
}));

const prisma = getPrismaClient();

let projectId: string;
let accountId: string;

beforeEach(async () => {
  const {user, project} = await factories.createUserWithProject();
  const domain = await factories.createDomain({projectId: project.id, domain: `imap-${project.id}.example.com`});
  const account = await prisma.emailAccount.create({
    data: {
      projectId: project.id, userId: user.id, domainId: domain.id, from: `mail@${domain.domain}`,
      status: 'ACTIVE', imapVerifiedAt: new Date(), imapCredentialCiphertext: 'fixture',
      imapConfig: {folders: ['INBOX']},
    },
  });
  projectId = project.id;
  accountId = account.id;
});

describe('IMAP folder leases', () => {
  it('allows one concurrent holder and rejects stale and cross-project operations', async () => {
    const leases = await Promise.all([1, 2, 3].map(() => EmailAccountService.acquireImapLease(projectId, accountId, 'INBOX')));
    expect(leases.filter(Boolean)).toHaveLength(1);
    expect(leases.find(Boolean)?.generation).toBe(1);
    expect(await EmailAccountService.acquireImapLease(projectId, accountId, 'Other')).toBeNull();
    expect(await EmailAccountService.renewImapLease('other-project', accountId, 'INBOX', 1)).toBeNull();

    await prisma.emailAccountSyncState.updateMany({where: {emailAccountId: accountId}, data: {leaseExpiresAt: new Date(0)}});
    expect(await EmailAccountService.renewImapLease(projectId, accountId, 'INBOX', 1)).toBeNull();
    expect(await EmailAccountService.acquireImapLease(projectId, accountId, 'INBOX')).toMatchObject({generation: 2});
    expect(await EmailAccountService.releaseImapLease(projectId, accountId, 'INBOX', 1)).toBe(false);
    expect(await EmailAccountService.renewImapLease(projectId, accountId, 'INBOX', 2)).toMatchObject({expiresAt: expect.any(Date)});
    expect(await EmailAccountService.releaseImapLease(projectId, accountId, 'INBOX', 2)).toBe(true);
  });

  it('rediscovers pending receipts, respects UID gaps, and isolates mailbox epochs', async () => {
    const lease = await EmailAccountService.acquireImapLease(projectId, accountId, 'INBOX');
    const input = {
      projectId, accountId, folder: 'INBOX', generation: lease!.generation,
      uidValidity: '1', fromUid: 1n, throughUid: 6n, uids: [3n, 5n],
    };
    const ids = await EmailAccountService.recordImapScan(input);
    expect(ids).toHaveLength(2);
    const checkpoint = () => prisma.emailAccountSyncState.findUniqueOrThrow({
      where: {emailAccountId_folder: {emailAccountId: accountId, folder: 'INBOX'}},
    });
    expect((await checkpoint()).lastContiguousProcessedUid).toBe(2n);
    await prisma.inboundMessageReceipt.update({where: {id: ids![1]}, data: {status: 'PROCESSED'}});
    expect(await EmailAccountService.recordImapScan({...input, fromUid: 3n})).toEqual([ids![0]]);
    expect((await checkpoint()).lastContiguousProcessedUid).toBe(2n);

    await prisma.inboundMessageReceipt.update({where: {id: ids![0]}, data: {status: 'QUARANTINED'}});
    expect(await EmailAccountService.recordImapScan({...input, fromUid: 3n})).toEqual([]);
    expect((await checkpoint()).lastContiguousProcessedUid).toBe(6n);
    expect(await EmailAccountService.recordImapScan({...input, generation: lease!.generation + 1, uidValidity: '2'})).toBeNull();
    const newIds = await EmailAccountService.recordImapScan({...input, uidValidity: '2'});
    expect(newIds).toHaveLength(2);
    expect(newIds).not.toEqual(ids);
    expect(await checkpoint()).toMatchObject({uidValidity: '2', lastContiguousProcessedUid: 2n});
  });

  it.each([{automated: false, foreignSender: false, inFlight: false}, {automated: true, foreignSender: false, inFlight: false},
    {automated: false, foreignSender: true, inFlight: false}, {automated: false, foreignSender: false, inFlight: true}])(
    'correlates a reply only to its sender and run: %j', async ({automated, foreignSender, inFlight}) => {
    const account = await prisma.emailAccount.findUniqueOrThrow({where: {id: accountId}});
    const contact = await factories.createContact({projectId, email: 'lead@example.com', subscribed: false});
    const workflow = await factories.createWorkflow({projectId});
    const run = await factories.createWorkflowExecution(workflow.id, contact.id);
    const otherRun = await factories.createWorkflowExecution(workflow.id, contact.id);
    await prisma.workflowExecution.updateMany({where: {id: {in: [run.id, otherRun.id]}}, data: {emailAccountId: accountId}});
    const rfcMessageId = `<original@${account.from.split('@')[1]}>`;
    const base = {projectId, contactId: contact.id, emailAccountId: accountId, workflowExecutionId: run.id,
      from: account.from, subject: 'Test', body: '<p>Test</p>', sourceType: 'WORKFLOW' as const};
    const originalState = inFlight
      ? {status: 'SENDING' as const, sentAt: null, smtpSubmissionStartedAt: new Date(), smtpOutcome: 'SUBMISSION_STARTED'}
      : {status: 'SENT' as const, sentAt: new Date()};
    const original = await prisma.email.create({data: {...base, ...originalState, rfcMessageId}});
    const pending = await prisma.email.create({data: {...base, status: 'SCHEDULED'}});
    const lease = (await EmailAccountService.acquireImapLease(projectId, accountId, 'INBOX'))!;
    const [receiptId] = (await EmailAccountService.recordImapScan({projectId, accountId, folder: 'INBOX',
      generation: lease.generation, uidValidity: '1', fromUid: 1n, throughUid: 1n, uids: [1n]}))!;
    await EmailAccountService.releaseImapLease(projectId, accountId, 'INBOX', lease.generation);
    const source = Buffer.from([
      `From: ${foreignSender ? 'another@example.com' : contact.email}`, `To: ${account.from}`, 'Subject: Re: Test',
      'Message-ID: <reply@example.com>', `In-Reply-To: ${rfcMessageId}`,
      `Auto-Submitted: ${automated ? 'auto-replied' : 'no'}`, '', 'Reply <body>', '',
    ].join('\r\n'));
    const fetch = vi.spyOn(EmailAccountService, 'fetchImapReceipt').mockResolvedValue({state: 'FETCHED', source});
    try {
      const shouldStop = !automated && !foreignSender;
      expect(await EmailService.processImapReceipt(receiptId!)).toEqual({state: 'PROCESSED', stopped: shouldStop});
      expect(await EmailService.processImapReceipt(receiptId!)).toEqual({state: 'ALREADY_HANDLED'});
      expect(fetch).toHaveBeenCalledOnce();
      expect(await prisma.workflowExecution.findUniqueOrThrow({where: {id: run.id}})).toMatchObject({
        status: shouldStop ? 'CANCELLED' : 'RUNNING', exitReason: shouldStop ? 'HUMAN_REPLY' : null,
      });
      expect(await prisma.workflowExecution.findUniqueOrThrow({where: {id: otherRun.id}})).toMatchObject({status: 'RUNNING'});
      expect(await prisma.email.findUniqueOrThrow({where: {id: pending.id}})).toMatchObject({status: shouldStop ? 'CANCELLED' : 'SCHEDULED'});
      expect(await prisma.contact.findUniqueOrThrow({where: {id: contact.id}})).toMatchObject({subscribed: false});
      const event = await prisma.event.findMany({where: {projectId, name: 'email.received'}});
      expect(event).toHaveLength(1);
      expect(event[0]?.data).toMatchObject({originalEmailId: foreignSender ? null : original.id, automated, stopped: shouldStop,
        replyBeforeAcceptanceRecorded: inFlight});
      expect(await prisma.email.findUniqueOrThrow({where: {id: original.id}})).toMatchObject(originalState);
    } finally {
      fetch.mockRestore();
    }
  });

  it('re-enqueues the same durable receipt after a queue outage and defers on lease contention', async () => {
    const scan = vi.spyOn(EmailAccountService, 'reconcileImapFolder').mockImplementation(async () => {
      const lease = (await EmailAccountService.acquireImapLease(projectId, accountId, 'INBOX'))!;
      try {
        return (await EmailAccountService.recordImapScan({projectId, accountId, folder: 'INBOX',
          generation: lease.generation, uidValidity: '1', fromUid: 1n, throughUid: 1n, uids: [1n]}))!;
      } finally {
        await EmailAccountService.releaseImapLease(projectId, accountId, 'INBOX', lease.generation);
      }
    });
    const enqueue = vi.spyOn(inboundEmailQueue, 'addBulk').mockRejectedValueOnce(new Error('Redis unavailable'));
    try {
      const job = {kind: 'folder' as const, projectId, accountId, folder: 'INBOX'};
      await expect(processImapReconcileJob(job)).rejects.toThrow('Redis unavailable');
      const receipt = await prisma.inboundMessageReceipt.findFirstOrThrow({where: {emailAccountId: accountId}});
      expect(receipt.status).toBe('DISCOVERED');
      await processImapReconcileJob(job);
      expect(enqueue).toHaveBeenCalledTimes(2);
      expect(enqueue.mock.calls[0]).toEqual(enqueue.mock.calls[1]);
      expect(enqueue.mock.calls[1]?.[0]).toEqual([{name: 'process-receipt', data: {receiptId: receipt.id}, opts: {jobId: `imap-receipt-${receipt.id}`}}]);
      const lease = (await EmailAccountService.acquireImapLease(projectId, accountId, 'INBOX'))!;
      try {
        await expect(processInboundEmailJob(receipt.id)).rejects.toThrow('IMAP_RECEIPT_DEFERRED');
        expect(await prisma.inboundMessageReceipt.count({where: {emailAccountId: accountId, status: 'DISCOVERED'}})).toBe(1);
      } finally {
        await EmailAccountService.releaseImapLease(projectId, accountId, 'INBOX', lease.generation);
      }
      const queued = await inboundEmailQueue.getJob(`imap-receipt-${receipt.id}`);
      expect(queued?.data).toEqual({receiptId: receipt.id});
      const account = await prisma.emailAccount.findUniqueOrThrow({where: {id: accountId}});
      const source = Buffer.from(`From: recovery@example.com\r\nTo: ${account.from}\r\nSubject: Recovery\r\n\r\nBody\r\n`);
      const fetch = vi.spyOn(EmailAccountService, 'fetchImapReceipt').mockResolvedValueOnce({state: 'DEFERRED'})
        .mockResolvedValue({state: 'FETCHED', source});
      try {
        await expect(processInboundEmailJob(queued!.data.receiptId)).rejects.toThrow('IMAP_RECEIPT_DEFERRED');
        expect(await prisma.inboundMessageReceipt.findUniqueOrThrow({where: {id: receipt.id}})).toMatchObject({status: 'DISCOVERED'});
        await expect(processInboundEmailJob(queued!.data.receiptId)).resolves.toMatchObject({state: 'PROCESSED'});
        await expect(processInboundEmailJob(queued!.data.receiptId)).resolves.toMatchObject({state: 'ALREADY_HANDLED'});
        expect(await prisma.event.count({where: {projectId, name: 'email.received'}})).toBe(1);
        await processImapReconcileJob(job);
        expect(await prisma.emailAccountSyncState.findFirst({where: {emailAccountId: accountId}}))
          .toMatchObject({lastContiguousProcessedUid: 1n});
      } finally {
        fetch.mockRestore();
        await queued?.remove();
      }
    } finally {
      scan.mockRestore();
      enqueue.mockRestore();
    }
  });

  it('audits a scoped replay behind the checkpoint without rewinding discovery', async () => {
    const lease = (await EmailAccountService.acquireImapLease(projectId, accountId, 'INBOX'))!;
    const scan = {projectId, accountId, folder: 'INBOX', generation: lease.generation,
      uidValidity: '1', fromUid: 1n, throughUid: 1n, uids: [1n]};
    const [id] = (await EmailAccountService.recordImapScan(scan))!;
    await EmailAccountService.releaseImapLease(projectId, accountId, 'INBOX', lease.generation);
    const poison = vi.spyOn(EmailAccountService, 'fetchImapReceipt').mockResolvedValue({state: 'FETCHED', source: Buffer.alloc(513 * 1024)});
    try {
      await expect(processInboundEmailJob(id!)).resolves.toEqual({state: 'QUARANTINED'});
      expect(await prisma.inboundMessageReceipt.findUniqueOrThrow({where: {id}}))
        .toMatchObject({status: 'QUARANTINED', errorCategory: 'INVALID_OR_UNSUPPORTED_MIME', emailId: null});
    } finally {
      poison.mockRestore();
    }
    const next = (await EmailAccountService.acquireImapLease(projectId, accountId, 'INBOX'))!;
    await EmailAccountService.recordImapScan({...scan, generation: next.generation});
    await EmailAccountService.releaseImapLease(projectId, accountId, 'INBOX', next.generation);
    await expect(EmailAccountService.requestImapReplay('another-project', accountId, id!, null)).rejects.toThrow('not eligible');
    expect(await EmailAccountService.requestImapReplay(projectId, accountId, id!, null)).toEqual({receiptId: id, status: 'DISCOVERED'});
    await expect(EmailAccountService.requestImapReplay(projectId, accountId, id!, null)).rejects.toThrow('not eligible');
    expect(await EmailAccountService.findImapReplayReceipts(projectId, accountId, 'INBOX')).toEqual([id]);
    expect(await prisma.event.count({where: {projectId, name: 'email.inbound.replay-requested'}})).toBe(1);
    const cursor = () => prisma.emailAccountSyncState.findFirst({where: {emailAccountId: accountId}});
    expect(await cursor()).toMatchObject({lastContiguousProcessedUid: 1n});
    const account = await prisma.emailAccount.findUniqueOrThrow({where: {id: accountId}});
    const source = Buffer.from(`From: replay@example.com\r\nTo: ${account.from}\r\nSubject: Synthetic replay\r\nMessage-ID: <replayed@example.com>\r\n\r\nReplay body\r\n`);
    const fetch = vi.spyOn(EmailAccountService, 'fetchImapReceipt').mockResolvedValue({state: 'FETCHED', source});
    try {
      const attempts = await Promise.allSettled([processInboundEmailJob(id!), processInboundEmailJob(id!)]);
      expect(attempts.some(attempt => attempt.status === 'fulfilled' && attempt.value.state === 'PROCESSED')).toBe(true);
      for (const attempt of attempts) {
        if (attempt.status === 'rejected') expect(attempt.reason).toMatchObject({message: 'IMAP_RECEIPT_DEFERRED'});
      }
      expect(await processInboundEmailJob(id!)).toEqual({state: 'ALREADY_HANDLED'});
      expect(await prisma.inboundMessageReceipt.findUniqueOrThrow({where: {id}})).toMatchObject({status: 'PROCESSED'});
      expect(await prisma.event.count({where: {projectId, name: 'email.received'}})).toBe(1);
      expect(await cursor()).toMatchObject({lastContiguousProcessedUid: 1n});
    } finally {
      fetch.mockRestore();
    }
  });

  it('hands off repeated IDLE wakeups only after the folder is available to the next worker', async () => {
    const observe = vi.spyOn(EmailAccountService, 'observeImapFolder').mockImplementation(async (project, account, folder) => {
      const lease = await EmailAccountService.acquireImapLease(project, account, folder);
      if (!lease) return false;
      return EmailAccountService.releaseImapLease(project, account, folder, lease.generation);
    });
    const add = imapReconcileQueue.add.bind(imapReconcileQueue);
    let expectedGeneration = 2;
    const enqueue = vi.spyOn(imapReconcileQueue, 'add').mockImplementation(async (...args) => {
      // Check at the queue boundary, not after the connector has returned.
      const workerLease = await EmailAccountService.acquireImapLease(projectId, accountId, 'INBOX');
      expect(workerLease?.generation).toBe(expectedGeneration);
      await EmailAccountService.releaseImapLease(projectId, accountId, 'INBOX', workerLease!.generation);
      return add(...args);
    });
    const signal = new AbortController().signal;
    try {
      for (let i = 0; i < 3; i++) {
        expect(await observeAndReconcile({projectId, accountId, folder: 'INBOX'}, signal)).toBe(true);
        const job = await enqueue.mock.results.at(-1)?.value;
        expect(job?.data).toMatchObject({kind: 'folder', projectId, accountId, folder: 'INBOX'});
        await job?.remove();
        expectedGeneration += 2;
      }
    } finally {
      enqueue.mockRestore();
      observe.mockRestore();
    }
  });

  const smtpProbeCases = [
    ...(process.env.SMTP_FIXTURE_ENABLED === 'true' ? ['auth-rejected', 'wrong-hostname'] : []),
    ...(process.env.SMTP_DOWNGRADE_FIXTURE_ENABLED === 'true' ? ['no-starttls'] : []),
  ];
  for (const scenario of smtpProbeCases) it(`fails closed without exposing SMTP probe detail: ${scenario}`, async () => {
    const host = scenario === 'wrong-hostname' ? 'wrong.smtp.127.0.0.1.nip.io' : 'smtp.127.0.0.1.nip.io';
    const implicit = scenario === 'wrong-hostname';
    const account = await prisma.emailAccount.findUniqueOrThrow({where: {id: accountId}});
    vi.stubEnv('EMAIL_ACCOUNT_ALLOWED_MAIL_HOSTS', host);
    try {
      await EmailAccountService.update(projectId, accountId, {smtp: {host, port: implicit ? 465 : 587,
        security: implicit ? 'TLS' : 'STARTTLS', authMethod: 'PASSWORD', username: account.from},
        smtpPassword: scenario === 'auth-rejected' ? 'wrong-fixture-password' : 'fixture-password'});
      await prisma.emailAccount.update({where: {id: accountId}, data: {smtpVerifiedAt: new Date()}});
      await expect(EmailAccountService.probe(projectId, accountId, 'smtp')).resolves.toEqual({ok: false, reason: 'CONNECTION_PROBE_FAILED'});
      expect(await prisma.emailAccount.findUniqueOrThrow({where: {id: accountId}}))
        .toMatchObject({smtpVerifiedAt: null, smtpAuthorizedAt: null});
    } finally {
      vi.unstubAllEnvs();
    }
  });

  it('retains outbound SMTP intent after account deletion and refuses SES fallback', async () => {
    const contact = await factories.createContact({projectId, email: 'lead@example.com'});
    const account = await prisma.emailAccount.findUniqueOrThrow({where: {id: accountId}});
    const email = await prisma.email.create({data: {projectId, contactId: contact.id, emailAccountId: accountId,
      from: account.from, subject: 'Pending touch', body: '<p>Test</p>', sourceType: 'WORKFLOW'}});
    await prisma.emailAccount.delete({where: {id: accountId}});
    await prisma.email.update({where: {id: email.id}, data: {requiresAccountSmtp: false}});
    expect(await prisma.email.findUniqueOrThrow({where: {id: email.id}})).toMatchObject({
      emailAccountId: null, requiresAccountSmtp: true, rfcMessageId: null,
    });
    await processEmailJob(email.id);
    expect(await prisma.email.findUniqueOrThrow({where: {id: email.id}})).toMatchObject({
      status: 'FAILED', error: 'EMAIL_ACCOUNT_INELIGIBLE', smtpSubmissionStartedAt: null, sentAt: null,
    });
  });

  it.each(['reply-first', 'submission-first', 'closed-window', 'suppressed', 'unsubscribe-after-claim', 'pause-after-claim',
    'run-pause-after-claim', 'run-cancel-after-claim', 'domain-pause-after-claim', 'membership-revoked-after-claim',
    ...(process.env.SMTP_FIXTURE_ENABLED === 'true' ? ['live-tls', 'live-starttls'] : [])])(
    'guards account SMTP submission: %s', async scenario => {
    const contact = await factories.createContact({projectId, email: 'lead@example.com', subscribed: true});
    const workflow = await factories.createWorkflow({projectId});
    await prisma.workflow.update({where: {id: workflow.id}, data: {enabled: true}});
    const run = await factories.createWorkflowExecution(workflow.id, contact.id);
    await prisma.workflowExecution.update({where: {id: run.id}, data: {emailAccountId: accountId}});
    const step = await factories.createWorkflowStep({workflowId: workflow.id, type: 'SEND_EMAIL'});
    const execution = await prisma.workflowStepExecution.create({data: {executionId: run.id, stepId: step.id}});
    const account = await prisma.emailAccount.findUniqueOrThrow({where: {id: accountId}});
    const live = scenario.startsWith('live-');
    const starttls = scenario === 'live-starttls';
    const smtpHost = live ? 'smtp.127.0.0.1.nip.io' : 'smtp.fixture.test';
    await EmailAccountService.update(projectId, accountId, {smtp: {host: smtpHost, port: starttls ? 587 : 465, security: starttls ? 'STARTTLS' : 'TLS',
      authMethod: 'PASSWORD', username: account.from}, smtpPassword: 'fixture-password'});
    await prisma.emailAccount.update({where: {id: accountId}, data: {status: 'ACTIVE', smtpVerifiedAt: new Date()}});
    await EmailAccountService.authorizeSmtpSender(projectId, accountId, account.userId);
    const email = await prisma.email.create({data: {projectId, contactId: contact.id, emailAccountId: accountId,
      workflowExecutionId: run.id, workflowStepExecutionId: execution.id, sourceType: 'WORKFLOW', from: account.from,
      subject: 'Touch', body: '<p>Test</p>', scheduledFor: new Date(Date.now() - 1000), smtpWindowClosesAt: new Date(Date.now() + 60000)}});
    if (scenario === 'closed-window' || scenario === 'suppressed') {
      if (scenario === 'closed-window') {
        await prisma.email.update({where: {id: email.id}, data: {smtpWindowClosesAt: new Date(0)}});
      } else {
        await prisma.contact.update({where: {id: contact.id}, data: {subscribed: false}});
      }
      const result = await EmailService.dispatchAccountEmail(projectId, email.id).finally(() => vi.unstubAllEnvs());
      expect(result).toEqual({claimed: false,
        reason: scenario === 'closed-window' ? 'SMTP_SEND_WINDOW_CLOSED' : 'RECIPIENT_INELIGIBLE'});
      expect(await prisma.email.findUniqueOrThrow({where: {id: email.id}})).toMatchObject({smtpAttemptCount: 0});
      return;
    }
    if (live) {
      vi.stubEnv('EMAIL_ACCOUNT_ALLOWED_MAIL_HOSTS', smtpHost);
      try {
        const claims = await Promise.allSettled([processEmailJob(email.id), processEmailJob(email.id)]);
        expect(claims.some(claim => claim.status === 'fulfilled')).toBe(true);
        for (const claim of claims) {
          // A serializable claim loser may be retried by BullMQ; it must not submit.
          if (claim.status === 'rejected') expect(claim.reason).toMatchObject({code: 'P2034'});
        }
        await processEmailJob(email.id);
        expect(await prisma.email.findUniqueOrThrow({where: {id: email.id}})).toMatchObject({
          status: 'SENT', smtpOutcome: 'ACCEPTED_BY_SMTP', providerQueueId: 'fixture-accepted',
          smtpAttemptCount: 1, deliveredAt: null,
        });
        const retry = await prisma.email.create({data: {projectId, contactId: contact.id, emailAccountId: accountId,
          workflowExecutionId: run.id, workflowStepExecutionId: execution.id, sourceType: 'WORKFLOW', from: account.from,
          subject: 'Retry fixture', body: '<p>Test</p>', scheduledFor: new Date(Date.now() - 1000),
          smtpWindowClosesAt: new Date(Date.now() + 3600000)}});
        for (let attempt = 1; attempt <= 3; attempt++) {
          await processEmailJob(retry.id);
          expect(await prisma.email.findUniqueOrThrow({where: {id: retry.id}})).toMatchObject({
            status: attempt < 3 ? 'SCHEDULED' : 'FAILED', smtpAttemptCount: attempt,
            smtpOutcome: 'RETRYABLE_REJECTION', sentAt: null,
          });
          if (attempt < 3) await prisma.email.update({where: {id: retry.id}, data: {scheduledFor: new Date(Date.now() - 1000)}});
        }
        await processEmailJob(retry.id);
        expect(await prisma.email.findUniqueOrThrow({where: {id: retry.id}})).toMatchObject({smtpAttemptCount: 3});
        for (const [subject, outcome, status] of [
          ['Permanent fixture', 'PERMANENT_REJECTION', 'FAILED'],
          ['Ambiguous fixture', 'AMBIGUOUS', 'SENDING'],
        ] as const) {
          const failure = await prisma.email.create({data: {projectId, contactId: contact.id, emailAccountId: accountId,
            workflowExecutionId: run.id, workflowStepExecutionId: execution.id, sourceType: 'WORKFLOW', from: account.from,
            subject, body: '<p>Test</p>', scheduledFor: new Date(Date.now() - 1000),
            smtpWindowClosesAt: new Date(Date.now() + 3600000)}});
          await processEmailJob(failure.id);
          await processEmailJob(failure.id);
          expect(await prisma.email.findUniqueOrThrow({where: {id: failure.id}})).toMatchObject({
            smtpOutcome: outcome, status, smtpAttemptCount: 1, sentAt: null, deliveredAt: null, providerQueueId: null,
          });
        }
        const healthMessage = {projectId, contactId: contact.id, emailAccountId: accountId,
          workflowExecutionId: run.id, workflowStepExecutionId: execution.id, sourceType: 'WORKFLOW' as const,
          from: account.from, subject: 'Health fixture', body: '<p>Test</p>'};
        await prisma.email.createMany({data: Array.from({length: 19}, (_, i) => ({...healthMessage,
          smtpSubmissionStartedAt: new Date(), smtpOutcome: i < 4 ? 'PERMANENT_REJECTION' : 'ACCEPTED_BY_SMTP',
          status: i < 4 ? 'FAILED' : 'SENT', sentAt: i < 4 ? null : new Date(),
        }))});
        const guarded = await prisma.email.create({data: {...healthMessage, scheduledFor: new Date(Date.now() - 1000),
          smtpWindowClosesAt: new Date(Date.now() + 60000)}});
        await processEmailJob(guarded.id);
        expect(await prisma.email.findUniqueOrThrow({where: {id: guarded.id}})).toMatchObject({
          smtpAttemptCount: 0, error: 'SMTP_HEALTH_THRESHOLD',
        });
        expect(await prisma.emailAccount.findUniqueOrThrow({where: {id: accountId}})).toMatchObject({status: 'PAUSED'});
        expect(await prisma.domain.findUniqueOrThrow({where: {id: account.domainId}})).toMatchObject({accountSmtpPausedAt: expect.any(Date)});
      } finally {
        vi.unstubAllEnvs();
      }
      return;
    }
    expect(await EmailService.claimAccountDispatch(projectId, email.id)).toMatchObject({claimed: true});
    const clientCreated = Promise.withResolvers<void>();
    const submitted = Promise.withResolvers<void>();
    const accepted = Promise.withResolvers<{accepted: string[]}>();
    const sendMail = vi.fn(() => { submitted.resolve(); return accepted.promise; });
    const transport = vi.spyOn(nodemailer, 'createTransport').mockImplementation(() => {
      clientCreated.resolve();
      return {sendMail, close: vi.fn()} as unknown as ReturnType<typeof nodemailer.createTransport>;
    });
    vi.stubEnv('EMAIL_ACCOUNT_ALLOWED_MAIL_HOSTS', smtpHost);
    try {
      if (scenario === 'submission-first') {
        // Simulate SMTP still working while the reply commits against the run.
        const submission = EmailAccountService.submitClaimedEmail(projectId, email.id);
        await Promise.race([submitted.promise, submission.then(() => { throw new Error('Submission was not started'); })]);
        await prisma.$transaction(tx => WorkflowExecutionService.stopOnAccountReply(tx, {projectId, accountId,
          contactId: contact.id, executionId: run.id}));
        accepted.resolve({accepted: [contact.email]});
        expect(await submission).toMatchObject({state: 'ACCEPTED_BY_SMTP'});
        expect(sendMail).toHaveBeenCalledOnce();
        expect(await prisma.email.findUniqueOrThrow({where: {id: email.id}})).toMatchObject({smtpOutcome: 'SUBMISSION_STARTED'});
        expect(await prisma.workflowExecution.findUniqueOrThrow({where: {id: run.id}})).toMatchObject({exitReason: 'HUMAN_REPLY'});
        return;
      }
      let submission: ReturnType<typeof EmailAccountService.submitClaimedEmail> | undefined;
      await prisma.$transaction(async tx => {
        if (scenario === 'unsubscribe-after-claim') {
          await tx.contact.update({where: {id: contact.id}, data: {subscribed: false}});
        } else if (scenario === 'pause-after-claim') {
          await tx.emailAccount.update({where: {id: accountId}, data: {status: 'PAUSED'}});
        } else if (scenario === 'run-pause-after-claim') {
          await tx.workflowExecution.update({where: {id: run.id}, data: {coldPausedAt: new Date()}});
        } else if (scenario === 'run-cancel-after-claim') {
          await tx.workflowExecution.update({where: {id: run.id}, data: {status: 'CANCELLED'}});
        } else if (scenario === 'domain-pause-after-claim') {
          await tx.domain.update({where: {id: account.domainId}, data: {accountSmtpPausedAt: new Date()}});
        } else if (scenario === 'membership-revoked-after-claim') {
          await tx.membership.delete({where: {userId_projectId: {userId: account.userId, projectId}}});
        } else {
          await WorkflowExecutionService.stopOnAccountReply(tx, {projectId, accountId, contactId: contact.id, executionId: run.id});
        }
        // The initial read sees the old committed state. The final marker must
        // wait for the transaction and evaluate the newly committed state.
        submission = EmailAccountService.submitClaimedEmail(projectId, email.id);
        await clientCreated.promise;
      });
      expect(await submission).toEqual({state: 'BLOCKED', reason: 'SMTP_SUBMISSION_FENCE_DENIED'});
      expect(sendMail).not.toHaveBeenCalled();
      expect(await prisma.email.findUniqueOrThrow({where: {id: email.id}})).toMatchObject({smtpSubmissionStartedAt: null, smtpAttemptCount: 0});
    } finally {
      transport.mockRestore();
      vi.unstubAllEnvs();
    }
  });

  it.each([false, true])('classifies an abandoned SMTP claim without resending (submission started: %s)', async started => {
    const contact = await factories.createContact({projectId, email: 'lead@example.com'});
    const account = await prisma.emailAccount.findUniqueOrThrow({where: {id: accountId}});
    const stale = new Date(Date.now() - 20 * 60 * 1000);
    const email = await prisma.email.create({data: {projectId, contactId: contact.id, emailAccountId: accountId,
      from: account.from, subject: 'Stale touch', body: '<p>Test</p>', sourceType: 'WORKFLOW', status: 'SENDING',
      updatedAt: stale, smtpSubmissionStartedAt: started ? stale : null,
      smtpOutcome: started ? 'SUBMISSION_STARTED' : 'CLAIMED'}});
    expect(await EmailService.recoverStaleAccountDispatches()).toBe(1);
    expect(await EmailService.recoverStaleAccountDispatches()).toBe(0);
    await processEmailJob(email.id);
    expect(await prisma.email.findUniqueOrThrow({where: {id: email.id}})).toMatchObject({
      status: started ? 'SENDING' : 'FAILED', smtpOutcome: started ? 'AMBIGUOUS' : 'ABANDONED_BEFORE_SUBMISSION', sentAt: null,
    });
    if (started) {
      await expect(EmailService.closeHeldAccountDispatch('wrong-project', accountId, email.id, account.userId)).rejects.toThrow('No matching');
      expect(await EmailService.closeHeldAccountDispatch(projectId, accountId, email.id, account.userId)).toEqual({outcome: 'CLOSED_UNKNOWN'});
      await processEmailJob(email.id);
      expect(await prisma.email.findUniqueOrThrow({where: {id: email.id}})).toMatchObject({status: 'FAILED', smtpOutcome: 'CLOSED_UNKNOWN', sentAt: null});
      expect(await prisma.event.count({where: {projectId, emailId: email.id, name: 'email.smtp.unknown-closed'}})).toBe(1);
    }
  });

  it('invalidates the active lease on pause, even if the account is reactivated', async () => {
    const lease = await EmailAccountService.acquireImapLease(projectId, accountId, 'INBOX');
    expect(lease?.generation).toBe(1);
    await EmailAccountService.update(projectId, accountId, {status: 'PAUSED'});
    expect(await EmailAccountService.acquireImapLease(projectId, accountId, 'INBOX')).toBeNull();
    // The fixture bypasses SMTP setup; only the lease semantics are under test.
    await prisma.emailAccount.update({where: {id: accountId}, data: {status: 'ACTIVE'}});
    expect(await EmailAccountService.renewImapLease(projectId, accountId, 'INBOX', 1)).toBeNull();
    expect(await EmailAccountService.acquireImapLease(projectId, accountId, 'INBOX')).toMatchObject({generation: 2});
  });
});
