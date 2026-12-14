import type {Contact, Email, Project} from '@plunk/db';
import {EmailSourceType, EmailStatus, Prisma, TrackingMode} from '@plunk/db';
import {toPrismaJson} from '@plunk/types';
import {simpleParser} from 'mailparser';
import sanitizeHtml from 'sanitize-html';
import signale from 'signale';

import {DASHBOARD_URI, LANDING_URI, STRIPE_ENABLED} from '../app/constants.js';
import {prisma} from '../database/prisma.js';
import {ConflictError, ErrorCode, HttpException, NotAllowed, NotFound} from '../exceptions/index.js';
import {accountEmailRecipientFilter} from '../utils/accountEmailRecipientFilter.js';
import {createTranslatorSync, detectCustomHtmlPatterns, renderTemplate} from '@plunk/shared';

import {BillingLimitService} from './BillingLimitService.js';
import {EmailAccountService} from './EmailAccountService.js';
import {WorkflowExecutionService} from './WorkflowExecutionService.js';
import {withSourceEmail} from './EmailHeaderService.js';
import {QueueService} from './QueueService.js';
import {ThrottleService} from './ThrottleService.js';

const SUBMISSION_HEALTH_WINDOW_MS = 24 * 60 * 60 * 1000;
const SUBMISSION_HEALTH_OUTCOMES = ['ACCEPTED_BY_SMTP', 'PERMANENT_REJECTION', 'AMBIGUOUS', 'CLOSED_UNKNOWN'];
const isSubmissionUnhealthy = (total: number, rejected: number) => total >= 20 && rejected / total >= 0.2;

interface Attachment {
  filename: string;
  content: string; // Base64 encoded
  contentType: string;
  contentId?: string;
  disposition?: 'attachment' | 'inline';
}

interface SendEmailParams {
  projectId: string;
  contactId: string;
  subject: string;
  body: string;
  from: string;
  fromName?: string;
  toName?: string;
  replyTo?: string;
  headers?: Record<string, string>;
  attachments?: Attachment[];
  templateId?: string;
  campaignId?: string;
  workflowExecutionId?: string;
  workflowStepExecutionId?: string;
  recipientEmail?: string; // Optional custom recipient email (overrides contact.email)
  isTransactional?: boolean; // Override source type to TRANSACTIONAL (e.g. for transactional campaigns)
  scheduledFor?: Date; // Transactional only: hold the email until then (`delivery.at`)
}

/**
 * Email Service
 * Builds and queues outbound email. The send itself is jobs/email-processor.ts, and the SES
 * events that follow it are handled by controllers/Webhooks.ts.
 */
export class EmailService {
  /** Process one durable UID receipt; mail bytes never enter the queue or database. */
  public static async processImapReceipt(receiptId: string) {
    const receipt = await prisma.inboundMessageReceipt.findFirst({
      where: {id: receiptId, status: 'DISCOVERED'},
      select: {emailAccountId: true, folder: true, uidValidity: true, uid: true,
        emailAccount: {select: {projectId: true}}},
    });
    if (!receipt) return {state: 'ALREADY_HANDLED' as const};
    const {emailAccountId: accountId, folder, uidValidity, uid, emailAccount: {projectId}} = receipt;
    const lease = await EmailAccountService.acquireImapLease(projectId, accountId, folder);
    if (!lease) return {state: 'DEFERRED' as const};
    try {
      const fetched = await EmailAccountService.fetchImapReceipt({projectId, accountId, folder, uidValidity, uid, generation: lease.generation});
      if (fetched.state === 'DEFERRED') return fetched;
      let message: Awaited<ReturnType<typeof this.parseAccountInbound>> = null;
      let quarantine = fetched.state === 'QUARANTINED' ? fetched.reason as string : null;
      if (fetched.state === 'FETCHED') {
        message = await this.parseAccountInbound(fetched.source);
        if (!message) quarantine = 'INVALID_OR_UNSUPPORTED_MIME';
      }
      return await prisma.$transaction(async tx => {
        // Follow the discovery lock order and use the DB clock. A credential change,
        // pause, or UID epoch change invalidates a fetch before it can affect a run.
        const [locked] = await tx.$queryRaw<{id: string; from: string; replyTo: string | null}[]>`
          SELECT r.id, a."from", a."replyTo" FROM email_account_sync_states s
          JOIN email_accounts a ON a.id = s."emailAccountId"
          JOIN projects p ON p.id = a."projectId"
          JOIN inbound_message_receipts r ON r."emailAccountId" = a.id AND r.folder = s.folder AND r."uidValidity" = s."uidValidity"
          WHERE r.id = ${receiptId} AND r.status = 'DISCOVERED' AND a.id = ${accountId} AND a."projectId" = ${projectId}
            AND NOT p.disabled AND a.status = 'ACTIVE' AND a."inboundEnabled" AND a."imapVerifiedAt" IS NOT NULL
            AND s.folder = ${folder} AND s."uidValidity" = ${uidValidity} AND s."leaseGeneration" = ${lease.generation}
            AND s."leaseExpiresAt" > clock_timestamp()
          FOR SHARE OF a, p FOR UPDATE OF s, r
        `;
        if (!locked) return {state: 'DEFERRED' as const};
        if (quarantine || !message) {
          await tx.inboundMessageReceipt.update({where: {id: receiptId}, data: {status: 'QUARANTINED', errorCategory: quarantine}});
          return {state: 'QUARANTINED' as const};
        }
        const {sender, recipients, subject, body, messageId, inReplyTo, references, automated} = message;
        const inbox = (locked.replyTo ?? locked.from).toLowerCase();
        if (!recipients.includes(inbox)) {
          await tx.inboundMessageReceipt.update({where: {id: receiptId}, data: {status: 'IGNORED', errorCategory: 'INBOUND_RECIPIENT_MISMATCH'}});
          return {state: 'IGNORED' as const};
        }
        if (messageId) {
          // UID rollover can expose retained mail again. Message-ID alone is
          // sender-controlled; only suppress a matching prior parsed message.
          const retained = await tx.inboundMessageReceipt.findFirst({
            where: {emailAccountId: accountId, folder, uidValidity: {not: uidValidity}, status: 'PROCESSED',
              providerMessageId: messageId, email: {projectId, from: sender, subject, body,
                headers: {equals: {messageId, inReplyTo, references, recipient: inbox, automated}}}},
            select: {id: true},
          });
          if (retained) {
            await tx.inboundMessageReceipt.update({where: {id: receiptId}, data: {
              status: 'IGNORED', providerMessageId: messageId, errorCategory: 'DUPLICATE_PRIOR_UID_EPOCH',
            }});
            return {state: 'IGNORED' as const};
          }
        }
        const threadIds = [...new Set([...inReplyTo, ...references])];
        const related = threadIds.length ? await tx.email.findMany({
          where: {projectId, emailAccountId: accountId, contact: {projectId, email: sender},
            sourceType: {in: ['WORKFLOW', 'CAMPAIGN']}, rfcMessageId: {in: threadIds},
            OR: [{sentAt: {not: null}}, {requiresAccountSmtp: true, smtpSubmissionStartedAt: {not: null},
              smtpOutcome: {in: ['SUBMISSION_STARTED', 'AMBIGUOUS']}}]},
          select: {id: true, contactId: true, workflowExecutionId: true, rfcMessageId: true, sourceType: true, sentAt: true},
        }) : [];
        const direct = related.filter(row => inReplyTo.includes(row.rfcMessageId!));
        const candidates = direct.length ? direct : related;
        const scopes = new Set(candidates.map(row => row.workflowExecutionId ?? row.id));
        const original = scopes.size === 1 ? [...threadIds].reverse().map(id => candidates.find(row => row.rfcMessageId === id)).find(Boolean) : undefined;
        const contact = await tx.contact.upsert({where: {projectId_email: {projectId, email: sender}},
          update: {}, create: {projectId, email: sender, subscribed: false}, select: {id: true}});
        const inbound = await tx.email.create({data: {projectId, emailAccountId: accountId, contactId: contact.id,
          from: sender, sourceType: 'INBOUND', status: 'RECEIVED', subject, body,
          headers: {messageId, inReplyTo, references, recipient: inbox, automated}}, select: {id: true}});
        const stopped = !automated && original?.sourceType === 'WORKFLOW' && original.workflowExecutionId
          ? await WorkflowExecutionService.stopOnAccountReply(tx, {projectId, accountId, contactId: original.contactId,
            executionId: original.workflowExecutionId}) : false;
        await tx.event.create({data: {projectId, contactId: contact.id, emailId: inbound.id, name: 'email.received',
          data: {receiptId, originalEmailId: original?.id ?? null, automated, stopped,
            replyBeforeAcceptanceRecorded: Boolean(original && !original.sentAt)}}});
        await tx.inboundMessageReceipt.update({where: {id: receiptId}, data: {
          status: 'PROCESSED', emailId: inbound.id, providerMessageId: messageId, errorCategory: null,
        }});
        return {state: 'PROCESSED' as const, stopped};
      });
    } finally {
      await EmailAccountService.releaseImapLease(projectId, accountId, folder, lease.generation);
    }
  }

  private static async parseAccountInbound(source: Buffer) {
    if (!source.length || source.length > 512 * 1024) return null;
    try {
      const parsed = await simpleParser(source, {skipHtmlToText: true, skipImageLinks: true});
      const from = parsed.from?.value ?? [];
      const sender = from.length === 1 ? from[0]?.address?.trim().toLowerCase() : undefined;
      if (!sender || sender.length > 254 || !/^[^\s@<>]+@[^\s@<>]+$/.test(sender) || parsed.attachments.length) return null;
      const addresses = [parsed.to, parsed.cc].flatMap(value => value ?? []);
      const recipients = addresses.flatMap(value => value.value.flatMap(address => address.address?.toLowerCase() ?? []));
      const subject = (parsed.subject ?? '').replace(/[\u0000-\u001f\u007f]/g, ' ').slice(0, 998);
      const text = parsed.text ?? '';
      const html = parsed.html || '';
      if (Buffer.byteLength(html) > 256 * 1024 || Buffer.byteLength(text) > 256 * 1024) return null;
      // No remote images, styles, or attachments are retained in inbound copy.
      const body = html ? sanitizeHtml(html) : `<pre>${text.replaceAll('&', '&').replaceAll('<', '<').replaceAll('>', '>')}</pre>`;
      const ids = (value: string | string[] | undefined) => (Array.isArray(value) ? value.join(' ') : value ?? '')
        .match(/<[^<>\s@]+@[^<>\s@]+>/g)?.filter(id => id.length <= 254).slice(-32) ?? [];
      const automated = (parsed.headers.has('auto-submitted') && String(parsed.headers.get('auto-submitted')).trim().toLowerCase() !== 'no') ||
        parsed.headers.has('list-id') || parsed.headers.has('x-autoreply') || parsed.headers.has('x-autorespond') ||
        /^(bulk|list|junk|auto_reply)$/i.test(String(parsed.headers.get('precedence') ?? '').trim()) ||
        parsed.headers.has('content-type') && /multipart\/report/i.test(parsed.headerLines.find(header => header.key === 'content-type')?.line ?? '');
      return {sender, recipients, subject, body, messageId: ids(parsed.messageId)[0] ?? null,
        inReplyTo: ids(parsed.inReplyTo), references: ids(parsed.references), automated};
    } catch {
      return null;
    }
  }
  private static async submissionHealth(tx: Prisma.TransactionClient, projectId: string, now: Date, scope: Prisma.EmailWhereInput) {
    const groups = await tx.email.groupBy({by: ['smtpOutcome'], where: {projectId, requiresAccountSmtp: true,
      smtpSubmissionStartedAt: {gte: new Date(+now - SUBMISSION_HEALTH_WINDOW_MS)},
      smtpOutcome: {in: SUBMISSION_HEALTH_OUTCOMES}, ...scope}, _count: {_all: true}});
    const total = groups.reduce((sum, entry) => sum + entry._count._all, 0);
    const rejected = groups.reduce((sum, entry) => sum + (entry.smtpOutcome === 'ACCEPTED_BY_SMTP' ? 0 : entry._count._all), 0);
    return {total, rejected, unhealthy: isSubmissionUnhealthy(total, rejected)};
  }

  public static async accountSubmissionHealth(
    tx: Prisma.TransactionClient,
    projectId: string,
    accounts: {id: string; domainId: string}[],
    now: Date,
  ) {
    if (!accounts.length) return new Set<string>();
    const domainIds = [...new Set(accounts.map(account => account.domainId))];
    // Include every local account in those domains, not just the campaign's rotation.
    const groups = await tx.$queryRaw<{accountId: string; domainId: string; outcome: string; count: bigint}[]>`
      SELECT a.id AS "accountId", a."domainId", e."smtpOutcome" AS outcome, count(*) AS count
      FROM email_accounts a JOIN emails e ON e."emailAccountId" = a.id
      WHERE a."projectId" = ${projectId} AND a."domainId" IN (${Prisma.join(domainIds)})
        AND e."projectId" = ${projectId} AND e."requiresAccountSmtp"
        AND e."smtpSubmissionStartedAt" >= ${new Date(+now - SUBMISSION_HEALTH_WINDOW_MS)}
        AND e."smtpOutcome" IN (${Prisma.join(SUBMISSION_HEALTH_OUTCOMES)})
      GROUP BY a.id, a."domainId", e."smtpOutcome"
    `;
    type Counts = {total: number; rejected: number};
    const byAccount = new Map<string, Counts>();
    const byDomain = new Map<string, Counts>();
    const add = (buckets: Map<string, Counts>, id: string, count: number, rejected: boolean) => {
      const bucket = buckets.get(id) ?? {total: 0, rejected: 0};
      bucket.total += count;
      if (rejected) bucket.rejected += count;
      buckets.set(id, bucket);
    };
    for (const group of groups) {
      const count = Number(group.count);
      const rejected = group.outcome !== 'ACCEPTED_BY_SMTP';
      add(byAccount, group.accountId, count, rejected);
      add(byDomain, group.domainId, count, rejected);
    }
    const unhealthy = (counts: Counts | undefined) => !!counts && isSubmissionUnhealthy(counts.total, counts.rejected);
    return new Set(accounts.filter(({id, domainId}) => unhealthy(byAccount.get(id)) || unhealthy(byDomain.get(domainId)))
      .map(({id}) => id));
  }

  public static async eligibleAccountContactIds(tx: Prisma.TransactionClient, projectId: string, contactIds: string[]) {
    if (!contactIds.length) return new Set<string>();
    const contacts = await tx.contact.findMany({
      where: {...accountEmailRecipientFilter(projectId), id: {in: contactIds}},
      select: {id: true},
    });
    return new Set(contacts.map(({id}) => id));
  }

  /** Claim and reserve capacity together; never perform SMTP I/O inside this transaction. */
  public static async claimAccountDispatch(projectId: string, emailId: string) {
    return prisma.$transaction(async tx => {
      const email = await tx.email.findFirst({
        where: {id: emailId, projectId},
        include: {
          project: {select: {disabled: true}},
          contact: {select: {userId: true}},
          emailAccount: {include: {domain: true}},
          campaign: {select: {status: true, projectId: true, accountBroadcastPausedAt: true}},
          workflowExecution: {include: {workflow: {select: {projectId: true, enabled: true}}}},
          workflowStepExecution: {select: {executionId: true, callbackTerminalAt: true, callbackEventId: true, status: true}},
        },
      });
      if (!email || ![EmailStatus.PENDING, EmailStatus.SCHEDULED].some(status => status === email.status)) {
        return {claimed: false as const, reason: 'DISPATCH_ALREADY_HANDLED'};
      }
      if (email.scheduledFor && email.scheduledFor > new Date()) return {claimed: false as const, reason: 'DISPATCH_NOT_DUE'};
      const account = email.emailAccount;
      if (email.project.disabled) return {claimed: false as const, reason: 'PROJECT_DISABLED'};
      if (!(await this.eligibleAccountContactIds(tx, projectId, [email.contactId])).has(email.contactId)) {
        return {claimed: false as const, reason: 'RECIPIENT_INELIGIBLE'};
      }
      if (email.sourceType === EmailSourceType.CAMPAIGN && !account) return {claimed: false as const, reason: 'CAMPAIGN_SENDER_REMOVED'};
      if (!account || account.projectId !== projectId || account.domain.projectId !== projectId || !account.domain.verified || account.domain.accountSmtpPausedAt ||
        account.status !== 'ACTIVE' || !account.smtpVerifiedAt || !account.smtpAuthorizedAt || !account.smtpCredentialCiphertext ||
        (account.inboundEnabled && !account.imapVerifiedAt) || email.from !== account.from || email.replyTo !== account.replyTo ||
        email.from.split('@').pop() !== account.domain.domain.toLowerCase()) {
        return {claimed: false as const, reason: 'EMAIL_ACCOUNT_INELIGIBLE'};
      }
      if (email.contact.userId && email.contact.userId !== account.userId && await tx.membership.findUnique({
        where: {userId_projectId: {userId: email.contact.userId, projectId}}, select: {userId: true},
      })) return {claimed: false as const, reason: email.sourceType === EmailSourceType.CAMPAIGN
        ? 'CAMPAIGN_CONTACT_OWNER_CHANGED' : 'EMAIL_ACCOUNT_INELIGIBLE'};
      const membership = await tx.membership.findUnique({where: {userId_projectId: {userId: account.userId, projectId}}, select: {userId: true}});
      if (!membership) return {claimed: false as const, reason: 'EMAIL_ACCOUNT_OWNER_NOT_MEMBER'};
      if (email.sourceType === EmailSourceType.CAMPAIGN) {
        if (email.campaign?.projectId !== projectId || email.campaign.status !== 'SENDING' || email.workflowExecutionId || email.workflowStepExecutionId) {
          return {claimed: false as const, reason: 'CAMPAIGN_INACTIVE'};
        }
        if (email.campaign.accountBroadcastPausedAt) return {claimed: false as const, reason: 'CAMPAIGN_PAUSED'};
        if (!await tx.email.findFirst({where: {id: emailId,
          ...EmailAccountService.campaignTouchFence(projectId, account.id, email.subject, email.body)}, select: {id: true}})) {
          return {claimed: false as const, reason: 'CAMPAIGN_CONTENT_OR_SENDER_MISMATCH'};
        }
      } else if (email.sourceType === EmailSourceType.WORKFLOW) {
        if (!email.scheduledFor || !email.smtpWindowClosesAt || email.smtpWindowClosesAt <= new Date()) {
          return {claimed: false as const, reason: 'SMTP_SEND_WINDOW_CLOSED'};
        }
        const run = email.workflowExecution;
        if (!run || run.workflow.projectId !== projectId || !run.workflow.enabled || run.contactId !== email.contactId ||
          run.emailAccountId !== account.id || run.coldPausedAt || !['RUNNING', 'WAITING'].includes(run.status) || email.campaignId ||
          email.workflowStepExecution?.executionId !== run.id) {
          return {claimed: false as const, reason: 'WORKFLOW_EXECUTION_INACTIVE'};
        }
      } else {
        return {claimed: false as const, reason: 'DISPATCH_SOURCE_INVALID'};
      }
      if (email.sourceType === EmailSourceType.WORKFLOW && email.workflowExecution?.coldSenderBound) {
        const current = await tx.email.findFirst({where: {id: email.id, projectId,
          ...EmailAccountService.workflowTouchFence(projectId, email)}, select: {id: true}});
        if (!current) return {claimed: false as const, reason: 'COLD_TOUCH_SNAPSHOT_MISMATCH'};
      // Preserve the original non-cadence behavior; campaign generation is a separate lifecycle.
      } else if (email.agentId && (!email.workflowStepExecution?.callbackTerminalAt || !email.workflowStepExecution.callbackEventId ||
        email.workflowStepExecution.status !== 'COMPLETED')) {
        return {claimed: false as const, reason: 'AGENT_CONTENT_NOT_READY'};
      }
      const now = new Date();
      // SMTP only supplies submission outcomes here, not downstream delivery or complaints.
      const accountHealth = await this.submissionHealth(tx, projectId, now, {emailAccountId: account.id});
      const domainHealth = await this.submissionHealth(tx, projectId, now, {emailAccount: {projectId, domainId: account.domainId}});
      if (accountHealth.unhealthy || domainHealth.unhealthy) {
        if (accountHealth.unhealthy) await tx.emailAccount.update({where: {id: account.id}, data: {status: 'PAUSED', statusReason: 'SMTP_HEALTH_THRESHOLD'}});
        if (domainHealth.unhealthy) await tx.domain.update({where: {id: account.domainId}, data: {accountSmtpPausedAt: now}});
        await tx.event.create({data: {projectId, name: 'email.smtp.health-paused', data: {accountId: account.id,
          domainId: account.domainId, accountHealth, domainHealth}}});
        return {claimed: false as const, reason: 'SMTP_HEALTH_THRESHOLD'};
      }
      const utcDayStart = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate()));
      const usage = await tx.email.count({where: {projectId, emailAccountId: account.id,
        OR: [{sentAt: {gte: utcDayStart}}, {status: EmailStatus.SENDING},
          {smtpOutcome: 'CLOSED_UNKNOWN', smtpSubmissionStartedAt: {gte: utcDayStart}}],
      }});
      if (usage >= (account.dailyLimit ?? 40)) return {claimed: false as const, reason: 'EMAIL_ACCOUNT_LIMIT_EXCEEDED'};
      const messageId = email.rfcMessageId ?? `<${email.id}@${account.domain.domain.toLowerCase()}>`;
      const changed = await tx.email.updateMany({where: {id: emailId, projectId, status: email.status, sentAt: null},
        data: {status: EmailStatus.SENDING, requiresAccountSmtp: true, rfcMessageId: messageId, error: null, smtpOutcome: 'CLAIMED'},
      });
      return changed.count === 1 ? {claimed: true as const, messageId} : {claimed: false as const, reason: 'DISPATCH_ALREADY_HANDLED'};
    }, {isolationLevel: Prisma.TransactionIsolationLevel.Serializable});
  }

  /** Classify an abandoned claim; never requeue an uncertain submission. */
  public static async recoverAccountDispatch(projectId: string, emailId: string) {
    const cutoff = new Date(Date.now() - 15 * 60 * 1000);
    const stale = {id: emailId, projectId, requiresAccountSmtp: true, status: EmailStatus.SENDING,
      sentAt: null, updatedAt: {lt: cutoff}};
    const unsubmitted = await prisma.email.updateMany({
      where: {...stale, smtpSubmissionStartedAt: null, smtpOutcome: 'CLAIMED'},
      data: {status: EmailStatus.FAILED, smtpOutcome: 'ABANDONED_BEFORE_SUBMISSION', error: 'SMTP_CLAIM_EXPIRED'},
    });
    if (unsubmitted.count) return 'ABANDONED_BEFORE_SUBMISSION';
    const uncertain = await prisma.email.updateMany({
      where: {...stale, OR: [{smtpOutcome: null}, {smtpOutcome: 'SUBMISSION_STARTED'}]},
      data: {smtpOutcome: 'AMBIGUOUS', error: 'SMTP_ABANDONED_SUBMISSION_HELD'},
    });
    return uncertain.count ? 'AMBIGUOUS' : 'UNCHANGED';
  }

  /** Bound work per sweep; held ambiguous messages are excluded from subsequent scans. */
  public static async recoverStaleAccountDispatches() {
    const cutoff = new Date(Date.now() - 15 * 60 * 1000);
    const rows = await prisma.email.findMany({
      where: {requiresAccountSmtp: true, status: EmailStatus.SENDING, sentAt: null, updatedAt: {lt: cutoff},
        OR: [{smtpOutcome: null}, {smtpOutcome: 'SUBMISSION_STARTED'}, {smtpOutcome: 'CLAIMED', smtpSubmissionStartedAt: null}]},
      orderBy: [{updatedAt: 'asc'}, {id: 'asc'}], take: 100, select: {id: true, projectId: true},
    });
    let recovered = 0;
    for (const row of rows) {
      if (await this.recoverAccountDispatch(row.projectId, row.id) !== 'UNCHANGED') recovered++;
    }
    return recovered;
  }

  /** Close an unknown result without declaring delivery or creating a new send. */
  public static async closeHeldAccountDispatch(projectId: string, accountId: string, emailId: string, actorUserId: string) {
    return prisma.$transaction(async tx => {
      const {count} = await tx.email.updateMany({
        where: {id: emailId, projectId, emailAccountId: accountId, requiresAccountSmtp: true,
          status: EmailStatus.SENDING, smtpOutcome: 'AMBIGUOUS', sentAt: null},
        data: {status: EmailStatus.FAILED, smtpOutcome: 'CLOSED_UNKNOWN', error: 'SMTP_UNKNOWN_CLOSED_BY_OPERATOR'},
      });
      if (!count) throw new NotAllowed('No matching held SMTP submission');
      await tx.event.create({data: {projectId, emailId, name: 'email.smtp.unknown-closed', data: {accountId, actorUserId}}});
      return {outcome: 'CLOSED_UNKNOWN' as const};
    });
  }

  /** Internal account transport operation reached by the gated email worker. */
  public static async dispatchAccountEmail(projectId: string, emailId: string) {
    const claim = await this.claimAccountDispatch(projectId, emailId);
    if (!claim.claimed) {
      if (claim.reason !== 'DISPATCH_ALREADY_HANDLED') {
        await prisma.email.updateMany({where: {id: emailId, projectId, requiresAccountSmtp: true, sentAt: null,
          status: {in: [EmailStatus.PENDING, EmailStatus.SCHEDULED]}}, data: {error: claim.reason}});
      }
      return claim;
    }

    // A crash or unexpected exception after the claim leaves SENDING in place.
    // Never resubmit a claimed row automatically: SMTP may already have accepted it.
    const result = await EmailAccountService.submitClaimedEmail(projectId, emailId);
    const accepted = result.state === 'ACCEPTED_BY_SMTP';
    const held = result.state === 'AMBIGUOUS';
    if (result.state === 'BLOCKED' && ['SMTP_SUBMISSION_FENCE_DENIED', 'SMTP_MESSAGE_OR_ACCOUNT_INVALID'].includes(result.reason)) {
      // A cold cadence control may have won after claim and before the marker. Retain the
      // same touch only for a known control denial, never after submission started.
      const {count} = await prisma.email.updateMany({where: {id: emailId, projectId, status: 'SENDING',
        smtpOutcome: 'CLAIMED', smtpSubmissionStartedAt: null, sourceType: 'WORKFLOW',
        workflowExecution: {coldSenderBound: true, status: {in: ['RUNNING', 'WAITING']}},
        OR: [{workflowExecution: {coldPausedAt: {not: null}}}, {workflowExecution: {workflow: {enabled: false}}},
          {project: {disabled: true}}, {emailAccount: {status: 'PAUSED'}},
          {emailAccount: {domain: {accountSmtpPausedAt: {not: null}}}}, {smtpWindowClosesAt: {lte: new Date()}}]},
        data: {status: 'SCHEDULED', smtpOutcome: 'BLOCKED', error: result.reason}});
      if (count) return {claimed: true as const, ...result};
    }
    if (result.state === 'BLOCKED' && ['SMTP_SUBMISSION_FENCE_DENIED', 'SMTP_MESSAGE_OR_ACCOUNT_INVALID'].includes(result.reason)) {
      const {count} = await prisma.email.updateMany({where: {id: emailId, projectId, status: 'SENDING', sourceType: 'CAMPAIGN',
        smtpOutcome: 'CLAIMED', smtpSubmissionStartedAt: null, campaign: {projectId, status: 'SENDING'},
        OR: [{campaign: {accountBroadcastPausedAt: {not: null}}}, {project: {disabled: true}},
          {emailAccount: {status: 'PAUSED'}}, {emailAccount: {domain: {accountSmtpPausedAt: {not: null}}}}]},
      data: {status: 'SCHEDULED', smtpOutcome: 'BLOCKED', error: result.reason}});
      if (count) return {claimed: true as const, ...result};
    }
    if (result.state === 'RETRYABLE_REJECTION') {
      const retryAt = new Date(Date.now() + 5 * 60 * 1000);
      const {count} = await prisma.email.updateMany({where: {id: emailId, projectId, status: EmailStatus.SENDING,
        rfcMessageId: claim.messageId, smtpOutcome: 'SUBMISSION_STARTED', smtpAttemptCount: {lt: 3},
        NOT: {workflowExecution: {status: 'CANCELLED'}},
        OR: [{sourceType: EmailSourceType.CAMPAIGN, campaign: {status: 'SENDING', projectId}}, {smtpWindowClosesAt: {gt: retryAt}}]},
        data: {status: EmailStatus.SCHEDULED, scheduledFor: retryAt, smtpSubmissionStartedAt: null,
          smtpOutcome: 'RETRYABLE_REJECTION', error: 'SMTP_RETRY_SCHEDULED'}});
      if (count) return {claimed: true as const, ...result, retryAt};
    }
    await prisma.email.updateMany({
      where: {id: emailId, projectId, status: EmailStatus.SENDING, sentAt: null, rfcMessageId: claim.messageId,
        ...(result.state === 'BLOCKED' && result.reason !== 'SMTP_AUTH_FAILED' ? {smtpSubmissionStartedAt: null} : {})},
      data: accepted ? {status: EmailStatus.SENT, sentAt: new Date(), error: null, smtpOutcome: result.state,
        providerQueueId: result.providerQueueId ?? null}
        : {status: held ? EmailStatus.SENDING : EmailStatus.FAILED, smtpOutcome: result.state,
          error: result.state === 'BLOCKED' ? result.reason : `SMTP_${result.state}`},
    });
    return {claimed: true as const, ...result};
  }

  public static async sendTransactionalEmail(params: SendEmailParams): Promise<Email> {
    // Marketing templates should not be sent to unsubscribed contacts even via the transactional API
    if (params.templateId) {
      const template = await prisma.template.findUnique({
        where: {id: params.templateId},
        select: {type: true},
      });

      if (template?.type === 'MARKETING') {
        const contact = await prisma.contact.findUnique({
          where: {id: params.contactId},
          select: {subscribed: true, email: true},
        });

        if (!contact?.subscribed) {
          throw new HttpException(
            400,
            `Cannot send marketing template to unsubscribed contact ${contact?.email || params.contactId}. Use a transactional template or send without a template.`,
          );
        }
      }
    }

    const limitCheck = await BillingLimitService.checkLimit(params.projectId, EmailSourceType.TRANSACTIONAL);

    if (!limitCheck.allowed) {
      throw new HttpException(429, limitCheck.message || 'Billing limit exceeded for transactional emails');
    }

    // Log warning if approaching limit (80%)
    if (limitCheck.warning) {
      signale.warn(`[BILLING_LIMIT] ${limitCheck.message}`);
    }

    const email = await prisma.email.create({
      data: {
        projectId: params.projectId,
        contactId: params.contactId,
        subject: params.subject,
        body: params.body,
        from: params.from,
        fromName: params.fromName,
        toName: params.toName,
        replyTo: params.replyTo,
        headers: params.headers ? toPrismaJson(params.headers) : undefined,
        attachments: params.attachments ? toPrismaJson(params.attachments) : undefined,
        sourceType: EmailSourceType.TRANSACTIONAL,
        templateId: params.templateId,
        status: params.scheduledFor ? EmailStatus.SCHEDULED : EmailStatus.PENDING,
        scheduledFor: params.scheduledFor,
      },
    });

    // A scheduled email counts in the month it was accepted, the same month the billing limit
    // was checked against.
    await BillingLimitService.incrementUsage(params.projectId, EmailSourceType.TRANSACTIONAL);

    // Queue email for sending; a scheduled one waits in the queue until its time
    const delay = params.scheduledFor ? Math.max(0, params.scheduledFor.getTime() - Date.now()) : undefined;
    await this.queueEmail(email.id, EmailSourceType.TRANSACTIONAL, delay);

    return email;
  }

  /**
   * One email of the project, as the email resource endpoints return it
   */
  public static async getEmail(projectId: string, emailId: string) {
    const email = await prisma.email.findFirst({
      where: {id: emailId, projectId},
      select: {
        id: true,
        status: true,
        sourceType: true,
        subject: true,
        scheduledFor: true,
        sentAt: true,
        createdAt: true,
        contact: {select: {id: true, email: true}},
      },
    });

    if (!email) {
      throw new NotFound('Email', emailId);
    }

    return email;
  }

  /**
   * Move a scheduled transactional email to a new time. Only an email still SCHEDULED can
   * move; the update decides, so it cannot race the email being sent.
   */
  public static async reschedule(projectId: string, emailId: string, scheduledFor: Date) {
    const moved = await prisma.email.updateMany({
      where: {id: emailId, projectId, status: EmailStatus.SCHEDULED, sourceType: EmailSourceType.TRANSACTIONAL},
      data: {scheduledFor},
    });

    if (moved.count === 0) {
      await this.assertScheduled(projectId, emailId);
    }

    await QueueService.rescheduleEmail(emailId, Math.max(0, scheduledFor.getTime() - Date.now()));
    await ThrottleService.shift(emailId, scheduledFor);

    return this.getEmail(projectId, emailId);
  }

  /**
   * Cancel a scheduled transactional email. It is kept as CANCELLED, not billed, and the
   * notification it held under `delivery.throttle` may be sent again straight away.
   */
  public static async cancelScheduled(projectId: string, emailId: string) {
    const cancelled = await prisma.email.updateMany({
      where: {id: emailId, projectId, status: EmailStatus.SCHEDULED, sourceType: EmailSourceType.TRANSACTIONAL},
      data: {status: EmailStatus.CANCELLED},
    });

    if (cancelled.count === 0) {
      await this.assertScheduled(projectId, emailId);
    }

    await QueueService.removeEmailJob(emailId);
    await ThrottleService.releaseForEmail(emailId);

    return this.getEmail(projectId, emailId);
  }

  /** Explain why an email could not be rescheduled or cancelled: missing, or no longer scheduled */
  private static async assertScheduled(projectId: string, emailId: string): Promise<never> {
    const email = await this.getEmail(projectId, emailId);

    throw new ConflictError(
      `Only scheduled transactional emails can be changed; this one is ${email.status.toLowerCase()}`,
      {status: email.status},
      ErrorCode.EMAIL_NOT_SCHEDULED,
    );
  }

  public static async sendCampaignEmail(params: SendEmailParams): Promise<Email> {
    let sourceType: EmailSourceType = EmailSourceType.CAMPAIGN;

    if (params.isTransactional) {
      sourceType = EmailSourceType.TRANSACTIONAL;
    } else if (params.templateId) {
      const template = await prisma.template.findUnique({
        where: {id: params.templateId},
        select: {type: true},
      });

      // A TRANSACTIONAL template sends as transactional, so it gets no unsubscribe footer
      if (template?.type === 'TRANSACTIONAL') {
        sourceType = EmailSourceType.TRANSACTIONAL;
      }
    }

    const limitCheck = await BillingLimitService.checkLimit(params.projectId, sourceType);

    if (!limitCheck.allowed) {
      throw new HttpException(
        429,
        limitCheck.message || `Billing limit exceeded for ${sourceType.toLowerCase()} emails`,
      );
    }

    // Log warning if approaching limit (80%)
    if (limitCheck.warning) {
      signale.warn(`[BILLING_LIMIT] ${limitCheck.message}`);
    }

    const email = await prisma.email.create({
      data: {
        projectId: params.projectId,
        contactId: params.contactId,
        subject: params.subject,
        body: params.body,
        from: params.from,
        fromName: params.fromName,
        replyTo: params.replyTo,
        headers: params.headers ? toPrismaJson(params.headers) : undefined,
        attachments: params.attachments ? toPrismaJson(params.attachments) : undefined,
        sourceType,
        templateId: params.templateId,
        campaignId: params.campaignId,
        status: EmailStatus.PENDING,
      },
    });

    await BillingLimitService.incrementUsage(params.projectId, sourceType);

    await this.queueEmail(email.id, sourceType);

    return email;
  }

  public static async sendWorkflowEmail(params: SendEmailParams): Promise<Email> {
    let sourceType: EmailSourceType = EmailSourceType.WORKFLOW;

    if (params.templateId) {
      const template = await prisma.template.findUnique({
        where: {id: params.templateId},
        select: {type: true},
      });

      // A TRANSACTIONAL template sends as transactional, so it gets no unsubscribe footer
      if (template?.type === 'TRANSACTIONAL') {
        sourceType = EmailSourceType.TRANSACTIONAL;
      }
    }

    // Transactional emails should always be sent regardless of subscription status
    // Custom recipient emails also bypass subscription checks (they're not in the contact list)
    if (sourceType !== EmailSourceType.TRANSACTIONAL && !params.recipientEmail) {
      const contact = await prisma.contact.findUnique({
        where: {id: params.contactId},
        select: {subscribed: true},
      });

      if (!contact?.subscribed) {
        signale.info(
          `[WORKFLOW] Skipping marketing email to unsubscribed contact ${params.contactId} in workflow execution ${params.workflowExecutionId}`,
        );
        // Workflows skip unsubscribed contacts silently, recording a FAILED email that is never sent
        return await prisma.email.create({
          data: {
            projectId: params.projectId,
            contactId: params.contactId,
            subject: params.subject,
            body: params.body,
            from: params.from,
            fromName: params.fromName,
            replyTo: params.replyTo,
            headers: params.headers ? toPrismaJson(params.headers) : undefined,
            attachments: params.attachments ? toPrismaJson(params.attachments) : undefined,
            sourceType,
            templateId: params.templateId,
            workflowExecutionId: params.workflowExecutionId,
            workflowStepExecutionId: params.workflowStepExecutionId,
            status: EmailStatus.FAILED,
            error: 'Contact is unsubscribed from marketing emails',
          },
        });
      }
    }

    const limitCheck = await BillingLimitService.checkLimit(params.projectId, sourceType);

    if (!limitCheck.allowed) {
      throw new HttpException(
        429,
        limitCheck.message || `Billing limit exceeded for ${sourceType.toLowerCase()} emails`,
      );
    }

    // Log warning if approaching limit (80%)
    if (limitCheck.warning) {
      signale.warn(`[BILLING_LIMIT] ${limitCheck.message}`);
    }

    // If custom recipient email is provided, store it in headers for later use
    const emailHeaders = params.headers ? {...params.headers} : {};
    if (params.recipientEmail) {
      emailHeaders['X-Plunk-Recipient-Override'] = params.recipientEmail;
    }

    const email = await prisma.email.create({
      data: {
        projectId: params.projectId,
        contactId: params.contactId,
        subject: params.subject,
        body: params.body,
        from: params.from,
        fromName: params.fromName,
        replyTo: params.replyTo,
        headers: Object.keys(emailHeaders).length > 0 ? toPrismaJson(emailHeaders) : undefined,
        attachments: params.attachments ? toPrismaJson(params.attachments) : undefined,
        sourceType,
        templateId: params.templateId,
        workflowExecutionId: params.workflowExecutionId,
        workflowStepExecutionId: params.workflowStepExecutionId,
        status: EmailStatus.PENDING,
      },
    });

    await BillingLimitService.incrementUsage(params.projectId, sourceType);

    await this.queueEmail(email.id, sourceType);

    return email;
  }

  /**
   * Render a single email's subject and body.
   *
   * Uses the shared Liquid renderer from @plunk/shared, which caches parsed templates,
   * so the per-email call sites here don't re-parse the same body for every recipient.
   * When rendering a known template for many contacts in one pass, prefer
   * `compileTemplate` to hoist the parse out of the loop entirely (see CampaignService).
   */
  public static format({subject, body, data}: {subject: string; body: string; data: Record<string, unknown>}): {
    subject: string;
    body: string;
  } {
    return {
      subject: renderTemplate(subject, data),
      body: renderTemplate(body, data),
    };
  }

  public static shouldTrackEmail(trackingMode: TrackingMode, sourceType: EmailSourceType): boolean {
    switch (trackingMode) {
      case TrackingMode.ENABLED:
        return true;
      case TrackingMode.DISABLED:
        return false;
      case TrackingMode.MARKETING_ONLY:
        // Track only campaigns and workflows (marketing), not transactional emails
        return sourceType !== EmailSourceType.TRANSACTIONAL;
      default:
        return true;
    }
  }

  /**
   * Wraps visual editor content with a full HTML document and prose styles.
   * Mirrors wrapEmailWithStyles() in apps/web/src/lib/emailStyles.ts so sent emails
   * match the preview modal exactly.
   */
  private static wrapWithEmailStyles(htmlBody: string): string {
    return `<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <style>
    /* Base reset */
    * { box-sizing: border-box; }
    body {
      margin: 0;
      padding: 16px;
      font-family: ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "Helvetica Neue", Arial, sans-serif;
      line-height: 1.5;
      color: #111827;
    }

    /* Tailwind Typography (prose) base styles */
    .prose {
      color: #374151;
      max-width: 600px;
    }
    .prose [class~="lead"] {
      color: #4b5563;
      font-size: 1.25em;
      line-height: 1.6;
      margin-top: 1.2em;
      margin-bottom: 1.2em;
    }
    .prose a {
      color: #3b82f6;
      text-decoration: underline;
      font-weight: 500;
    }
    .prose strong {
      color: #111827;
      font-weight: 600;
    }
    .prose ol, .prose ul {
      margin-top: 1.25em;
      margin-bottom: 1.25em;
      padding-left: 1.625em;
    }
    .prose li {
      margin-top: 0.5em;
      margin-bottom: 0.5em;
    }
    .prose ol > li {
      padding-left: 0.375em;
    }
    .prose ul > li {
      padding-left: 0.375em;
    }
    .prose > ul > li p {
      margin-top: 0.75em;
      margin-bottom: 0.75em;
    }
    .prose > ul > li > *:first-child {
      margin-top: 1.25em;
    }
    .prose > ul > li > *:last-child {
      margin-bottom: 1.25em;
    }
    .prose > ol > li > *:first-child {
      margin-top: 1.25em;
    }
    .prose > ol > li > *:last-child {
      margin-bottom: 1.25em;
    }
    .prose ul ul, .prose ul ol, .prose ol ul, .prose ol ol {
      margin-top: 0.75em;
      margin-bottom: 0.75em;
    }
    .prose hr {
      border: none;
      border-top: 1px solid #e5e7eb;
      margin-top: 3em;
      margin-bottom: 3em;
    }
    .prose blockquote {
      font-weight: 500;
      font-style: italic;
      color: #111827;
      border-left-width: 0.25rem;
      border-left-color: #e5e7eb;
      quotes: "\\201C""\\201D""\\2018""\\2019";
      margin-top: 1.6em;
      margin-bottom: 1.6em;
      padding-left: 1em;
    }
    .prose h1 {
      color: #111827;
      font-weight: 800;
      font-size: 2.25em;
      margin-top: 0;
      margin-bottom: 0.8888889em;
      line-height: 1.1111111;
    }
    .prose h2 {
      color: #111827;
      font-weight: 700;
      font-size: 1.5em;
      margin-top: 2em;
      margin-bottom: 1em;
      line-height: 1.3333333;
    }
    .prose h3 {
      color: #111827;
      font-weight: 600;
      font-size: 1.25em;
      margin-top: 1.6em;
      margin-bottom: 0.6em;
      line-height: 1.6;
    }
    .prose h4 {
      color: #111827;
      font-weight: 600;
      margin-top: 1.5em;
      margin-bottom: 0.5em;
      line-height: 1.5;
    }
    .prose img {
      margin-top: 2em;
      margin-bottom: 2em;
    }
    .prose figure {
      margin-top: 2em;
      margin-bottom: 2em;
    }
    .prose figure > * {
      margin-top: 0;
      margin-bottom: 0;
    }
    .prose code {
      color: #111827;
      font-weight: 600;
      font-size: 0.875em;
    }
    .prose code::before {
      content: "\`";
    }
    .prose code::after {
      content: "\`";
    }
    .prose pre {
      color: #e5e7eb;
      background-color: #1f2937;
      overflow-x: auto;
      font-size: 0.875em;
      line-height: 1.7142857;
      margin-top: 1.7142857em;
      margin-bottom: 1.7142857em;
      border-radius: 0.375rem;
      padding-top: 0.8571429em;
      padding-right: 1.1428571em;
      padding-bottom: 0.8571429em;
      padding-left: 1.1428571em;
    }
    .prose pre code {
      background-color: transparent;
      border-width: 0;
      border-radius: 0;
      padding: 0;
      font-weight: 400;
      color: inherit;
      font-size: inherit;
      font-family: inherit;
      line-height: inherit;
    }
    .prose pre code::before {
      content: none;
    }
    .prose pre code::after {
      content: none;
    }
    .prose table {
      width: 100%;
      table-layout: auto;
      text-align: left;
      margin-top: 2em;
      margin-bottom: 2em;
      font-size: 0.875em;
      line-height: 1.7142857;
      border-collapse: collapse;
    }
    .prose thead {
      border-bottom-width: 1px;
      border-bottom-color: #d1d5db;
    }
    .prose thead th {
      color: #111827;
      font-weight: 600;
      vertical-align: bottom;
      padding-right: 0.5714286em;
      padding-bottom: 0.5714286em;
      padding-left: 0.5714286em;
    }
    .prose tbody tr {
      border-bottom-width: 1px;
      border-bottom-color: #e5e7eb;
    }
    .prose tbody tr:last-child {
      border-bottom-width: 0;
    }
    .prose tbody td {
      vertical-align: top;
      padding-top: 0.5714286em;
      padding-right: 0.5714286em;
      padding-bottom: 0.5714286em;
      padding-left: 0.5714286em;
    }
    .prose p {
      margin-top: 1.25em;
      margin-bottom: 1.25em;
    }

    /* prose-sm modifier */
    .prose-sm {
      font-size: 0.875rem;
      line-height: 1.7142857;
    }
    .prose-sm p {
      margin-top: 1.1428571em;
      margin-bottom: 1.1428571em;
    }
    .prose-sm h1 {
      font-size: 2.1428571em;
      margin-top: 0;
      margin-bottom: 0.8em;
      line-height: 1.2;
    }
    .prose-sm h2 {
      font-size: 1.4285714em;
      margin-top: 1.6em;
      margin-bottom: 0.8em;
      line-height: 1.4;
    }
    .prose-sm h3 {
      font-size: 1.2857143em;
      margin-top: 1.5555556em;
      margin-bottom: 0.4444444em;
      line-height: 1.5555556;
    }
    .prose-sm h4 {
      margin-top: 1.4285714em;
      margin-bottom: 0.5714286em;
      line-height: 1.4285714;
    }
    .prose-sm img {
      margin-top: 1.7142857em;
      margin-bottom: 1.7142857em;
    }
    .prose-sm ol, .prose-sm ul {
      margin-top: 1.1428571em;
      margin-bottom: 1.1428571em;
      padding-left: 1.5714286em;
    }
    .prose-sm li {
      margin-top: 0.2857143em;
      margin-bottom: 0.2857143em;
    }

    /* max-w-none utility */
    .max-w-none {
      max-width: none;
    }

    /* Custom editor styles */
    .variable-highlight, .variable-placeholder, .variable-mention {
      background-color: #dbeafe;
      color: #1e40af;
      padding: 2px 6px;
      border-radius: 3px;
      font-family: 'Courier New', monospace;
      font-size: 14px;
      display: inline;
    }

    .prose table {
      border-collapse: collapse;
      width: 100%;
      margin: 16px 0;
    }

    .prose th, .prose td {
      border: 1px solid #e5e7eb;
      padding: 8px 12px;
      text-align: left;
      min-width: 100px;
    }

    .prose th {
      background-color: #f3f4f6;
      font-weight: 600;
    }

    .prose img {
      max-width: 100%;
      height: auto;
      display: block;
      margin: 16px 0;
    }

    .prose .resizable-image-wrapper {
      display: block;
      margin: 16px 0;
    }

    .prose .resizable-image-container {
      display: inline-block;
      position: relative;
      max-width: 100%;
    }

    .prose .resizable-image-container img {
      margin: 0;
    }
  </style>
</head>
<body>
  <div class="prose prose-sm max-w-none">
    ${htmlBody}
  </div>
</body>
</html>`;
  }

  /**
   * Add the unsubscribe footer and, when billing is enabled, the Plunk badge for free-tier projects
   */
  public static compile({
    content,
    contact,
    project,
    includeUnsubscribe = true,
    sourceEmailId,
  }: {
    content: string;
    contact: Contact;
    project: Project;
    includeUnsubscribe?: boolean;
    /**
     * Id of the email this footer is being rendered into, so an opt-out from the
     * footer link can be attributed to it. See {@link withSourceEmail}.
     */
    sourceEmailId?: string;
  }): string {
    // Wrap visual editor content with prose styles so the sent email matches the preview modal.
    // Custom HTML (from the HTML editor) already carries its own styles and is used as-is.
    let html = detectCustomHtmlPatterns(content) ? content : this.wrapWithEmailStyles(content);

    const unsubscribeHtml = includeUnsubscribe
      ? (() => {
          // A contact's own locale overrides the project language
          const contactLocale =
            contact.data &&
            typeof contact.data === 'object' &&
            !Array.isArray(contact.data) &&
            'locale' in contact.data &&
            typeof contact.data.locale === 'string'
              ? contact.data.locale
              : null;

          const translator = createTranslatorSync(contactLocale || project.language || 'en');
          const unsubscribeText = translator.t('email.footer.unsubscribeText', {
            projectName: project.name,
          });
          const updatePreferencesText = translator.t('email.footer.updatePreferences');

          return `<table align="center" width="100%" style="max-width: 480px; width: 100%; margin-left: auto; margin-right: auto; font-family: Inter, ui-sans-serif, system-ui, sans-serif, 'Apple Color Emoji', 'Segoe UI Emoji', 'Segoe UI Symbol', 'Noto Color Emoji'; border: 0; cellpadding: 0; cellspacing: 0;" role="presentation">
          <tbody>
            <tr>
              <td>
                <hr style="border: none; border-top: 1px solid #eaeaea; width: 100%; margin-top: 12px; margin-bottom: 12px;">
                <p style="font-size: 12px; line-height: 24px; margin: 16px 0; text-align: center; color: rgb(64, 64, 64);">
                  ${unsubscribeText}
                  <a href="${withSourceEmail(`${DASHBOARD_URI}/unsubscribe/${contact.id}`, sourceEmailId)}">${updatePreferencesText}</a>.
                </p>
              </td>
            </tr>
          </tbody>
        </table>`;
        })()
      : '';

    // No subscription means free tier, which carries the badge
    const badgeHtml =
      STRIPE_ENABLED && project.subscription === null
        ? `<table align="center" border="0" cellpadding="0" cellspacing="0" role="presentation" style="width:100%;">
          <tbody>
            <tr>
              <td style="direction:ltr;font-size:0px;padding:20px 0;text-align:center;">
                <div class="mj-column-per-100 mj-outlook-group-fix" style="font-size:0px;text-align:left;direction:ltr;display:inline-block;vertical-align:top;width:100%;">
                  <table border="0" cellpadding="0" cellspacing="0" role="presentation" style="vertical-align:top;" width="100%">
                    <tbody>
                      <tr>
                        <td align="center" style="font-size:0px;padding:10px 25px;word-break:break-word;">
                          <table border="0" cellpadding="0" cellspacing="0" role="presentation" style="border-collapse:collapse;border-spacing:0px;">
                            <tbody>
                              <tr>
                                <td style="width:180px;">
                                  <a href="${LANDING_URI}?ref=badge" target="_blank">
                                    <img alt="Powered by Plunk" height="auto" src="https://cdn.useplunk.com/badge.png" style="border:0;display:block;outline:none;text-decoration:none;height:auto;width:100%;font-size:13px;" width="180" />
                                  </a>
                                </td>
                              </tr>
                            </tbody>
                          </table>
                        </td>
                      </tr>
                    </tbody>
                  </table>
                </div>
              </td>
            </tr>
          </tbody>
        </table>`
        : '';

    const footerHtml = `${unsubscribeHtml}${badgeHtml}`;

    if (html.includes('</body>')) {
      html = html.replace('</body>', `${footerHtml}</body>`);
    } else {
      html = `${html}${footerHtml}`;
    }

    return html;
  }

  private static async queueEmail(emailId: string, sourceType: EmailSourceType, delay?: number): Promise<void> {
    await QueueService.queueEmail(emailId, sourceType, delay);
  }
}
