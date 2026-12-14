import {createCipheriv, createDecipheriv, randomBytes} from 'node:crypto';

import type {Prisma} from '@plunk/db';
import {EmailAccountSchemas} from '@plunk/shared';
import {ImapFlow} from 'imapflow';
import nodemailer from 'nodemailer';

import {DASHBOARD_URI, EMAIL_ACCOUNT_ENCRYPTION_KEY} from '../app/constants.js';
import {prisma} from '../database/prisma.js';
import {NotAllowed, NotFound} from '../exceptions/index.js';
import {accountEmailRecipientFilter} from '../utils/accountEmailRecipientFilter.js';
import {composeSmtpMarketing} from '../utils/emailContent.js';

const key = () => {
  const value = EMAIL_ACCOUNT_ENCRYPTION_KEY;
  if (!value || !/^[a-f0-9]{64}$/i.test(value)) throw new Error('EMAIL_ACCOUNT_ENCRYPTION_KEY must be a 32-byte hex key');
  return Buffer.from(value, 'hex');
};

function encrypt(value?: string | null) {
  if (!value) return null;
  const iv = randomBytes(12);
  const cipher = createCipheriv('aes-256-gcm', key(), iv);
  const ciphertext = Buffer.concat([cipher.update(value, 'utf8'), cipher.final()]);
  return `v1:${iv.toString('hex')}:${cipher.getAuthTag().toString('hex')}:${ciphertext.toString('hex')}`;
}

export function decryptCredential(value: string) {
  const [version, iv, tag, ciphertext] = value.split(':');
  if (version !== 'v1' || !iv || !tag || !ciphertext) throw new Error('Unsupported encrypted credential');
  const decipher = createDecipheriv('aes-256-gcm', key(), Buffer.from(iv, 'hex'));
  decipher.setAuthTag(Buffer.from(tag, 'hex'));
  return Buffer.concat([decipher.update(Buffer.from(ciphertext, 'hex')), decipher.final()]).toString('utf8');
}

function approvedMailHost(protocol: 'smtp' | 'imap', config: {host: string; security: 'TLS' | 'STARTTLS'; port: number}) {
  const host = config.host.toLowerCase();
  const portAllowed = protocol === 'smtp'
    ? (config.security === 'TLS' ? config.port === 465 : config.port === 587)
    : (config.security === 'TLS' ? config.port === 993 : config.port === 143);
  const allowedHosts = (process.env.EMAIL_ACCOUNT_ALLOWED_MAIL_HOSTS ?? '').split(',').map(value => value.trim().toLowerCase());
  if (!/^[a-z0-9-]+(?:\.[a-z0-9-]+)+$/.test(host) || !/[a-z]/.test(host.split('.').at(-1) ?? '')
    || !allowedHosts.includes(host) || !portAllowed) {
    throw new NotAllowed('The mail endpoint is not allowed by this deployment');
  }
  return host;
}

function connectionSummary(config: unknown) {
  if (!config || typeof config !== 'object' || !('authMethod' in config) || config.authMethod !== 'PASSWORD') return null;
  return {authMethod: config.authMethod, username: '********'};
}

const safe = <T extends {
  smtpCredentialCiphertext?: string | null;
  imapCredentialCiphertext?: string | null;
  smtpCredentialKeyVersion?: string | null;
  imapCredentialKeyVersion?: string | null;
  smtpConfig?: unknown;
  imapConfig?: unknown;
}>(row: T) => {
  const {
    smtpCredentialCiphertext, imapCredentialCiphertext, smtpCredentialKeyVersion: _smtpKey,
    imapCredentialKeyVersion: _imapKey, smtpConfig, imapConfig, ...rest
  } = row;
  return {
    ...rest, smtpConfigured: Boolean(smtpConfig && smtpCredentialCiphertext),
    imapConfigured: Boolean(imapConfig && imapCredentialCiphertext),
    smtp: connectionSummary(smtpConfig), imap: connectionSummary(imapConfig),
  };
};

const SAMPLE_LIMIT = 100;
const RECENT_MS = 60 * 60 * 1000;
const ageSeconds = (now: number, date?: Date | null) => date == null ? null : Math.max(0, Math.floor((now - date.getTime()) / 1000));

export class EmailAccountService {
  /** Project-admin snapshot. Never query message content or return free-form stored values. */
  static async getMailboxDiagnostics(projectId: string, accountId: string) {
  const now = Date.now();
  const cutoff = new Date(now - RECENT_MS);
  return prisma.$transaction(async tx => {
    // Fixed query/result budgets, even on accounts with a large receipt history.
    await tx.$executeRaw`SET LOCAL statement_timeout = '1500ms'`;
    const account = await tx.emailAccount.findFirst({where: {id: accountId, projectId}, select: {
      status: true, inboundEnabled: true, imapVerifiedAt: true, smtpVerifiedAt: true, smtpAuthorizedAt: true,
      imapConfig: true, project: {select: {disabled: true}}, domain: {select: {accountSmtpPausedAt: true}},
    }});
    if (!account) throw new NotFound('Email account');
    const config = EmailAccountSchemas.update.safeParse({imap: account.imapConfig});
    const folders = [...new Set(config.success ? config.data.imap?.folders ?? [] : [])];
    const states = await tx.emailAccountSyncState.findMany({where: {emailAccountId: accountId, folder: {in: folders}},
      take: folders.length, select: {folder: true, lastSuccessfulScanAt: true, leaseExpiresAt: true}});

    const pending = await tx.inboundMessageReceipt.findMany({where: {emailAccountId: accountId, status: {in: ['DISCOVERED', 'PROCESSING']}},
      orderBy: [{createdAt: 'asc'}, {id: 'asc'}], take: SAMPLE_LIMIT + 1, select: {createdAt: true}});
    const quarantined = await tx.inboundMessageReceipt.findMany({where: {emailAccountId: accountId, status: 'QUARANTINED', updatedAt: {gte: cutoff}},
      take: SAMPLE_LIMIT + 1, select: {id: true}});
    const held = await tx.email.findMany({where: {projectId, emailAccountId: accountId, requiresAccountSmtp: true,
      status: 'SENDING', sentAt: null, smtpOutcome: 'AMBIGUOUS'},
      orderBy: [{updatedAt: 'asc'}, {id: 'asc'}], take: SAMPLE_LIMIT + 1, select: {updatedAt: true}});
    const count = (rows: unknown[]) => ({count: Math.min(rows.length, SAMPLE_LIMIT), truncated: rows.length > SAMPLE_LIMIT});
    return {
      observedAt: new Date(now).toISOString(),
      sampleLimit: SAMPLE_LIMIT,
      flags: {imapJobs: process.env.EMAIL_ACCOUNT_IMAP_JOBS_ENABLED === 'true'},
      account: {status: account.status, projectDisabled: account.project.disabled, inboundEnabled: account.inboundEnabled,
        imapConfigured: folders.length > 0, imapVerified: !!account.imapVerifiedAt, smtpVerified: !!account.smtpVerifiedAt,
        smtpAuthorized: !!account.smtpAuthorizedAt, smtpDomainPaused: !!account.domain?.accountSmtpPausedAt},
      folders: folders.map((folder, index) => {
        const state = states.find(row => row.folder === folder);
        return {slot: index + 1, lastScanAgeSeconds: ageSeconds(now, state?.lastSuccessfulScanAt),
          leaseActive: Boolean(state?.leaseExpiresAt && state.leaseExpiresAt.getTime() > now)};
      }),
      pendingReceipts: {...count(pending), oldestAgeSeconds: ageSeconds(now, pending[0]?.createdAt)},
      recentQuarantinedReceipts: {...count(quarantined), windowSeconds: RECENT_MS / 1000},
      ambiguousSubmissions: {...count(held), oldestHeldAgeSeconds: ageSeconds(now, held[0]?.updatedAt)},
    };
  }, {maxWait: 1000, timeout: 4000});
  }

  static async list(projectId: string) {
    const rows = await prisma.emailAccount.findMany({where: {projectId}, orderBy: {createdAt: 'desc'}});
    return rows.map(safe);
  }

  static async get(projectId: string, id: string) {
    const row = await prisma.emailAccount.findFirst({where: {id, projectId}});
    if (!row) throw new NotFound('Email account');
    return safe(row);
  }

  static async create(projectId: string, data: {
    from: string; fromName?: string; replyTo?: string; userId: string; domainId: string; dailyLimit?: number;
    smtp?: Prisma.InputJsonValue; imap?: Prisma.InputJsonValue; smtpPassword?: string; imapPassword?: string;
  }) {
    const [member, domain] = await Promise.all([
      prisma.membership.findUnique({where: {userId_projectId: {userId: data.userId, projectId}}}),
      prisma.domain.findFirst({where: {id: data.domainId, projectId, verified: true}}),
    ]);
    if (!member) throw new NotAllowed('Email account owner must be a project member');
    if (!domain || data.from.split('@').at(-1)?.toLowerCase() !== domain.domain.toLowerCase()) throw new NotAllowed('Sender address must use a verified project domain');
    const row = await prisma.emailAccount.create({data: {
      projectId, userId: data.userId, domainId: data.domainId, from: data.from.toLowerCase(), fromName: data.fromName,
      replyTo: data.replyTo, dailyLimit: data.dailyLimit, smtpConfig: data.smtp, imapConfig: data.imap,
      smtpCredentialCiphertext: encrypt(data.smtpPassword), imapCredentialCiphertext: encrypt(data.imapPassword),
      smtpCredentialKeyVersion: data.smtpPassword ? 'v1' : null, imapCredentialKeyVersion: data.imapPassword ? 'v1' : null,
      status: 'REQUIRES_SETUP',
      statusReason: 'SMTP and IMAP connection probes are required before activation',
    }});
    return safe(row);
  }

  static async update(projectId: string, id: string, data: {
    fromName?: string | null; replyTo?: string | null; dailyLimit?: number | null;
    status?: 'ACTIVE' | 'PAUSED' | 'REQUIRES_SETUP'; inboundEnabled?: boolean;
    smtp?: Prisma.InputJsonValue; imap?: Prisma.InputJsonValue;
    smtpPassword?: string | null; imapPassword?: string | null;
  }, actorUserId?: string | null) {
    const current = await prisma.emailAccount.findFirst({where: {id, projectId}});
    if (!current || current.statusReason === 'ACCOUNT_REMOVED') throw new NotFound('Email account');
    const {status, smtp, imap, smtpPassword, imapPassword, ...update} = data;
    const smtpChanged = smtp !== undefined || smtpPassword !== undefined;
    const imapChanged = imap !== undefined || imapPassword !== undefined;
    const inboundEnabled = update.inboundEnabled ?? current.inboundEnabled;
    const ready = !smtpChanged && Boolean(current.smtpConfig && current.smtpCredentialCiphertext && current.smtpVerifiedAt)
      && (!inboundEnabled || (!imapChanged && Boolean(current.imapConfig && current.imapCredentialCiphertext && current.imapVerifiedAt)));
    if (status === 'ACTIVE' && !ready) {
      throw new NotAllowed('Account must pass its configured SMTP and IMAP probes before activation');
    }

    // Editing an endpoint must not carry its previous secret to the new connection.
    const patch: Prisma.EmailAccountUpdateManyMutationInput = {...update};
    if (smtpChanged) {
      patch.smtpConfig = smtp;
      patch.smtpCredentialCiphertext = encrypt(smtpPassword);
      patch.smtpCredentialKeyVersion = smtpPassword ? 'v1' : null;
      patch.smtpVerifiedAt = null;
      patch.smtpAuthorizedAt = null;
    }
    if (imapChanged) {
      patch.imapConfig = imap;
      patch.imapCredentialCiphertext = encrypt(imapPassword);
      patch.imapCredentialKeyVersion = imapPassword ? 'v1' : null;
      patch.imapVerifiedAt = null;
    }
    const nextStatus = status ?? (current.status !== 'PAUSED' && (smtpChanged || imapChanged || (inboundEnabled && !ready && update.inboundEnabled === true)) ? 'REQUIRES_SETUP' : current.status);
    if (status !== undefined || nextStatus !== current.status) {
      patch.status = nextStatus;
      patch.statusReason = nextStatus === 'PAUSED' ? 'MANUALLY_PAUSED'
        : nextStatus === 'REQUIRES_SETUP' ? 'CONNECTION_PROBES_REQUIRED' : null;
    }
    // Compare the readiness inputs as well as the revision timestamp so an activation
    // cannot overwrite a credential revocation or a pause based on stale reads.
    return prisma.$transaction(async tx => {
      const result = await tx.emailAccount.updateMany({
        where: {
          id, projectId, updatedAt: current.updatedAt, status: current.status, statusReason: current.statusReason,
          smtpVerifiedAt: current.smtpVerifiedAt, imapVerifiedAt: current.imapVerifiedAt,
          smtpCredentialCiphertext: current.smtpCredentialCiphertext,
          imapCredentialCiphertext: current.imapCredentialCiphertext,
          inboundEnabled: current.inboundEnabled,
        },
        data: patch,
      });
      if (!result.count) throw new NotAllowed('Email account changed concurrently; retry the update');
      if (imapChanged || !inboundEnabled || nextStatus !== 'ACTIVE') {
        await tx.emailAccountSyncState.updateMany({where: {emailAccountId: id, leaseExpiresAt: {not: null}}, data: {leaseExpiresAt: null}});
      }
      if (actorUserId !== undefined && status !== undefined && status !== current.status) {
        await tx.event.create({data: {projectId, name: 'email.smtp.account-status-changed',
          data: {accountId: id, actorUserId, fromStatus: current.status, toStatus: status}}});
      }
      return safe(await tx.emailAccount.findFirstOrThrow({where: {id, projectId}}));
    });
  }

  /** An authenticated connectivity check, not proof of authorization to send as From. */
  static async probe(projectId: string, id: string, protocol: 'smtp' | 'imap') {
    const account = await prisma.emailAccount.findFirst({where: {id, projectId}});
    if (!account || account.statusReason === 'ACCOUNT_REMOVED') throw new NotFound('Email account');

    const ciphertext = protocol === 'smtp' ? account.smtpCredentialCiphertext : account.imapCredentialCiphertext;
    const parsed = EmailAccountSchemas.update.safeParse(protocol === 'smtp'
      ? {smtp: account.smtpConfig} : {imap: account.imapConfig});
    const config = parsed.success ? parsed.data[protocol] : undefined;
    const folders = parsed.success ? parsed.data.imap?.folders : undefined;
    if (!config || !ciphertext) throw new NotAllowed('The requested transport is not configured');

    // The allowlist is deployment-controlled, never project-controlled. Do not
    // connect to arbitrary addresses on behalf of the project API.
    const host = approvedMailHost(protocol, config);

    let password: string;
    try {
      password = decryptCredential(ciphertext);
    } catch {
      throw new NotAllowed('The requested transport credential could not be loaded');
    }
    const secure = config.security === 'TLS';
    const auth = {user: config.username, pass: password};
    const tls = {servername: host, rejectUnauthorized: true, minVersion: 'TLSv1.2' as const};
    try {
      if (protocol === 'smtp') {
        const client = nodemailer.createTransport({
          host, port: config.port, secure, auth, tls, requireTLS: !secure,
          connectionTimeout: 5000, greetingTimeout: 5000, socketTimeout: 10000,
          logger: false, debug: false,
        });
        try {
          await client.verify();
        } finally {
          client.close();
        }
      } else {
        const client = new ImapFlow({
          host, port: config.port, secure, auth, tls, doSTARTTLS: !secure,
          connectionTimeout: 5000, greetingTimeout: 5000, socketTimeout: 10000,
          logger: false, disableAutoIdle: true,
        });
        client.on('error', () => {}); // Protocol errors are returned as a redacted result below.
        let deadline: ReturnType<typeof setTimeout> | undefined;
        try {
          await Promise.race([
            (async () => {
              await client.connect();
              for (const folder of folders ?? []) {
                const mailbox = await client.mailboxOpen(folder, {readOnly: true});
                if (!mailbox.uidValidity) throw new Error('Mailbox UID validity is unavailable');
              }
            })(),
            new Promise<never>((_, reject) => {
              deadline = setTimeout(() => reject(new Error('IMAP probe timed out')), 15000);
            }),
          ]);
        } finally {
          clearTimeout(deadline);
          client.close();
        }
      }
    } catch {
      // An old successful probe must not survive a failed re-check. Guard the
      // write so a stale probe cannot overwrite a concurrent rotation or pause.
      const {count} = await prisma.emailAccount.updateMany({
        where: {id, projectId, updatedAt: account.updatedAt, status: account.status, statusReason: account.statusReason},
        data: {
          ...(protocol === 'smtp' ? {smtpVerifiedAt: null, smtpAuthorizedAt: null} : {imapVerifiedAt: null}),
          ...(account.status !== 'PAUSED' && (protocol === 'smtp' || account.inboundEnabled)
            ? {status: 'REQUIRES_SETUP', statusReason: 'CONNECTION_PROBE_FAILED'} : {}),
        },
      });
      if (!count) throw new NotAllowed('Email account changed during the probe; retry the probe');
      return {ok: false as const, reason: 'CONNECTION_PROBE_FAILED' as const};
    }

    const verifiedAt = new Date();
    const {count} = await prisma.emailAccount.updateMany({
      where: {id, projectId, updatedAt: account.updatedAt, status: account.status, statusReason: account.statusReason},
      data: protocol === 'smtp' ? {smtpVerifiedAt: verifiedAt} : {imapVerifiedAt: verifiedAt},
    });
    if (!count) throw new NotAllowed('Email account changed during the probe; retry the probe');
    return {ok: true as const, verifiedAt};
  }

  static async setSmtpDomainPause(projectId: string, domainId: string, paused: boolean, actorUserId: string) {
    return prisma.$transaction(async tx => {
      const pausedAt = paused ? new Date() : null;
      const {count} = await tx.domain.updateMany({where: {id: domainId, projectId}, data: {accountSmtpPausedAt: pausedAt}});
      if (!count) throw new NotFound('Domain');
      await tx.event.create({data: {projectId, name: 'email.smtp.domain-pause-changed', data: {domainId, paused, actorUserId}}});
      return {pausedAt};
    });
  }

  static async authorizeSmtpSender(projectId: string, id: string, actorUserId: string) {
    return prisma.$transaction(async tx => {
      const account = await tx.emailAccount.findFirst({where: {id, projectId, smtpVerifiedAt: {not: null},
        smtpCredentialCiphertext: {not: null}, domain: {projectId, verified: true}}});
      if (!account) throw new NotAllowed('A verified domain and successful SMTP probe are required');
      const now = new Date();
      const {count} = await tx.emailAccount.updateMany({where: {id, projectId, updatedAt: account.updatedAt},
        data: {smtpAuthorizedAt: now}});
      if (!count) throw new NotAllowed('Email account changed; retry sender authorization');
      await tx.event.create({data: {projectId, name: 'email.smtp.sender-authorized', data: {accountId: id, actorUserId}}});
      return {authorizedAt: now};
    });
  }

  /** Match the scheduled snapshot against its committed visit, not merely a callback flag. */
  static workflowTouchFence(projectId: string, email: {
    agentId: string | null; templateId: string | null; subject: string; body: string;
    workflowExecution: {currentStepId: string | null} | null;
  }): Prisma.EmailWhereInput {
    const currentStepId = email.workflowExecution?.currentStepId ?? '';
    const template = {id: email.templateId ?? '', projectId, type: 'COLD' as const};
    const visit = {stepId: currentStepId, status: 'WAITING' as const};
    if (!email.agentId) return {workflowExecution: {currentStepId},
      workflowStepExecution: {...visit, agentDefinitionId: null}, template};
    const fallback = email.templateId;
    return {
      agent: {id: email.agentId, projectId},
      workflowExecution: {currentStepId, currentStep: {AND: [
        {config: {path: ['content', 'mode'], equals: 'AGENT'}},
        {config: {path: ['content', 'agentId'], equals: email.agentId}},
        ...(fallback ? [{config: {path: ['content', 'fallback', 'templateId'], equals: fallback}}] : []),
      ]}},
      workflowStepExecution: {...visit, agentDefinitionId: email.agentId, callbackTerminalAt: {not: null},
        ...(fallback ? {agentOutcome: {in: ['FAILED', 'TIMED_OUT', 'TRIGGER_FAILED', 'CANCELLED']},
          agentFallback: {equals: {templateId: email.templateId, subject: email.subject, body: email.body}}}
          : {agentOutcome: 'GENERATED', callbackEventId: {not: null},
            agentResult: {equals: {subject: email.subject, body: email.body}}})},
      ...(fallback ? {template} : {}),
    };
  }

  static campaignTouchFence(projectId: string, accountId: string, subject: string, body: string): Prisma.EmailWhereInput {
    return {projectId, requiresAccountSmtp: true, sourceType: 'CAMPAIGN', campaignSenderAccountId: accountId,
      workflowExecutionId: null, workflowStepExecutionId: null,
      campaign: {projectId, status: 'SENDING', type: 'MARKETING', accountBroadcastPausedAt: null, AND: [
        {accountBroadcastConfig: {path: ['version'], equals: 1}},
        {OR: [
          {AND: [{accountBroadcastConfig: {path: ['sender', 'mode'], equals: 'FIXED'}},
            {accountBroadcastConfig: {path: ['sender', 'emailAccountId'], equals: accountId}}]},
          {AND: [{accountBroadcastConfig: {path: ['sender', 'mode'], equals: 'ROTATE'}},
            {accountBroadcastConfig: {path: ['sender', 'emailAccountIds'], array_contains: [accountId]}}]},
        ]},
        {OR: [
          {accountBroadcastConfig: {path: ['content', 'mode'], equals: 'STATIC'}, generation: null},
          {accountBroadcastConfig: {path: ['content', 'mode'], equals: 'AGENT'},
            generation: {outcome: {in: ['GENERATED', 'FALLBACK']}, completedAt: {not: null}, subject, body}},
        ]},
      ]},
    };
  }

  /** Transport primitive for an already claimed dispatch. Does not reserve, retry, or enqueue. */
  static async submitClaimedEmail(projectId: string, emailId: string) {
    const eligible: Prisma.EmailWhereInput = {id: emailId, projectId, status: 'SENDING', sentAt: null,
        requiresAccountSmtp: true, smtpSubmissionStartedAt: null, rfcMessageId: {not: null},
        project: {disabled: false}, contact: accountEmailRecipientFilter(projectId),
        emailAccount: {projectId, status: 'ACTIVE', smtpVerifiedAt: {not: null}, smtpAuthorizedAt: {not: null},
          domain: {projectId, verified: true, accountSmtpPausedAt: null},
          user: {memberships: {some: {projectId}}},
          OR: [{inboundEnabled: false}, {imapVerifiedAt: {not: null}}]},
        OR: [
          {sourceType: 'CAMPAIGN', campaign: {projectId, status: 'SENDING', accountBroadcastPausedAt: null}},
          {sourceType: 'WORKFLOW', scheduledFor: {lte: new Date()}, smtpWindowClosesAt: {gt: new Date()},
            workflowExecution: {status: {in: ['RUNNING', 'WAITING']}, coldPausedAt: null, workflow: {projectId, enabled: true}}},
        ],
    };
    const email = await prisma.email.findFirst({where: eligible,
      select: {from: true, fromName: true, replyTo: true, subject: true, body: true, rfcMessageId: true,
        contactId: true, workflowExecutionId: true, workflowStepExecutionId: true, campaignId: true, agentId: true,
        templateId: true, workflowExecution: {select: {coldSenderBound: true, currentStepId: true}},
        contact: {select: {email: true, userId: true}}, emailAccount: {select: {id: true, updatedAt: true, userId: true, domainId: true,
          from: true, replyTo: true, smtpConfig: true, smtpCredentialCiphertext: true}}},
    });
    const account = email?.emailAccount;
    if (!email || !account || email.from !== account.from || email.replyTo !== account.replyTo ||
      !email.rfcMessageId || !/^<[^<>\s@]+@[^<>\s@]+>$/.test(email.rfcMessageId) ||
      /[\u0000-\u001f\u007f]/.test(email.subject) || !account.smtpCredentialCiphertext) {
      return {state: 'BLOCKED' as const, reason: 'SMTP_MESSAGE_OR_ACCOUNT_INVALID'};
    }
    const parsed = EmailAccountSchemas.update.safeParse({smtp: account.smtpConfig});
    const config = parsed.success ? parsed.data.smtp : undefined;
    if (!config) return {state: 'BLOCKED' as const, reason: 'SMTP_CONFIGURATION_INVALID'};
    if (config.username.toLowerCase() !== account.from) {
      return {state: 'BLOCKED' as const, reason: 'SMTP_SENDER_NOT_AUTHORIZED'};
    }
    let host: string;
    let password: string;
    try {
      host = approvedMailHost('smtp', config);
      password = decryptCredential(account.smtpCredentialCiphertext);
    } catch {
      return {state: 'BLOCKED' as const, reason: 'SMTP_CONFIGURATION_INVALID'};
    }
    const prior = email.workflowExecutionId ? await prisma.email.findFirst({
      where: {projectId, contactId: email.contactId, emailAccountId: account.id, workflowExecutionId: email.workflowExecutionId,
        sourceType: 'WORKFLOW', requiresAccountSmtp: true, smtpOutcome: 'ACCEPTED_BY_SMTP', sentAt: {not: null}, rfcMessageId: {not: null}},
      orderBy: [{sentAt: 'desc'}, {id: 'desc'}], select: {rfcMessageId: true},
    }) : null;
    const parent = prior?.rfcMessageId && /^<[^<>\s@]+@[^<>\s@]+>$/.test(prior.rfcMessageId) ? prior.rfcMessageId : undefined;
    // Prepare transport-only decorations before the fence, which compares the original snapshot.
    const content = email.campaignId
      ? composeSmtpMarketing(email.body, DASHBOARD_URI, email.contactId, emailId)
      : {html: email.body};
    const secure = config.security === 'TLS';
    const client = nodemailer.createTransport({
      host, port: config.port, secure, requireTLS: !secure,
      auth: {user: config.username, pass: password},
      tls: {servername: host, rejectUnauthorized: true, minVersion: 'TLSv1.2'},
      connectionTimeout: 5000, greetingTimeout: 5000, socketTimeout: 15000,
      logger: false, debug: false, disableFileAccess: true, disableUrlAccess: true,
    });
    try {
      // Single-use submission fence. A denial leaves the transport untouched.
      const markSubmission = (db: Pick<Prisma.TransactionClient, 'email'>) => db.email.updateMany({where: {AND: [eligible, {
        emailAccount: {id: account.id, updatedAt: account.updatedAt}, contact: {email: email.contact.email, userId: email.contact.userId},
        workflowExecutionId: email.workflowExecutionId, workflowStepExecutionId: email.workflowStepExecutionId,
        campaignId: email.campaignId, agentId: email.agentId, emailAccountId: account.id,
        ...(email.workflowExecutionId ? {workflowExecution: {contactId: email.contactId, emailAccountId: account.id},
          workflowStepExecution: {executionId: email.workflowExecutionId,
            ...(email.agentId && !email.workflowExecution?.coldSenderBound
              ? {callbackTerminalAt: {not: null}, callbackEventId: {not: null}, status: 'COMPLETED'} : {})}} : {}),
        from: email.from, fromName: email.fromName, replyTo: email.replyTo, subject: email.subject, body: email.body, rfcMessageId: email.rfcMessageId,
      }, {OR: [{sourceType: 'CAMPAIGN'}, {smtpWindowClosesAt: {gt: new Date()}}]},
        ...(email.workflowExecution?.coldSenderBound ? [this.workflowTouchFence(projectId, email)] : []),
        ...(email.campaignId ? [this.campaignTouchFence(projectId, account.id, email.subject, email.body)] : [])]},
        data: {smtpSubmissionStartedAt: new Date(), smtpOutcome: 'SUBMISSION_STARTED', smtpAttemptCount: {increment: 1}}});
      const {count} = await prisma.$transaction(async tx => {
        // Lock the controls before the final predicate; no SMTP I/O happens here.
        await tx.$queryRaw`SELECT id FROM projects WHERE id = ${projectId} FOR SHARE`;
        await tx.$queryRaw`SELECT id FROM email_accounts WHERE id = ${account.id} FOR SHARE`;
        await tx.$queryRaw`SELECT id FROM domains WHERE id = ${account.domainId} FOR SHARE`;
        await tx.$queryRaw`SELECT id FROM contacts WHERE id = ${email.contactId} FOR SHARE`;
        await tx.$queryRaw`SELECT 1 FROM memberships WHERE "userId" = ${account.userId} AND "projectId" = ${projectId} FOR SHARE`;
        // Match reply cancellation's run-before-email ordering.
        if (email.workflowExecutionId) {
          await tx.$queryRaw`SELECT id FROM workflow_executions WHERE id = ${email.workflowExecutionId} FOR UPDATE`;
        }
        if (email.contact.userId && email.contact.userId !== account.userId) {
          const owner = await tx.$queryRaw`SELECT 1 FROM memberships WHERE "userId" = ${email.contact.userId} AND "projectId" = ${projectId} FOR SHARE`;
          if ((owner as unknown[]).length) return {count: 0};
        }
        if (email.campaignId) await tx.$queryRaw`SELECT id FROM campaigns WHERE id = ${email.campaignId} AND "projectId" = ${projectId} FOR SHARE`;
        return markSubmission(tx);
      });
      if (!count) {
        client.close();
        return {state: 'BLOCKED' as const, reason: 'SMTP_SUBMISSION_FENCE_DENIED'};
      }
    } catch {
      client.close();
      // If the database acknowledgment was lost, do not submit or assume the
      // fence was never committed. Leave the claim for recovery.
      throw new Error('SMTP_SUBMISSION_FENCE_UNCONFIRMED');
    }
    try {
      const result = await client.sendMail({
        envelope: {from: account.from, to: [email.contact.email]},
        from: {name: email.fromName ?? '', address: account.from}, to: {name: '', address: email.contact.email},
        replyTo: account.replyTo ?? undefined, messageId: email.rfcMessageId, subject: email.subject,
        ...content,
        ...(parent ? {inReplyTo: parent, references: [parent]} : {}),
      });
      if (result.accepted.length !== 1) return {state: 'AMBIGUOUS' as const};
      // Store only a recognized, bounded queue identifier, never a raw transcript.
      const providerQueueId = /^250[ -](?:2\.\d+\.\d+ )?(?:OK: )?queued as ([a-z0-9_-]{1,128})$/i.exec(result.response ?? '')?.[1];
      return {state: 'ACCEPTED_BY_SMTP' as const, ...(providerQueueId ? {providerQueueId} : {})};
    } catch (error) {
      const code = error && typeof error === 'object' && 'code' in error ? error.code : undefined;
      const responseCode = error && typeof error === 'object' && 'responseCode' in error ? error.responseCode : undefined;
      if (code === 'EAUTH') {
        await prisma.$transaction(async tx => {
          const {count} = await tx.emailAccount.updateMany({where: {id: account.id, projectId,
            updatedAt: account.updatedAt, status: 'ACTIVE'},
            data: {status: 'PAUSED', statusReason: 'SMTP_AUTH_FAILED', smtpVerifiedAt: null, smtpAuthorizedAt: null}});
          if (count) await tx.event.create({data: {projectId, name: 'email.smtp.account-auto-paused',
            data: {accountId: account.id, reason: 'SMTP_AUTH_FAILED'}}});
        });
        return {state: 'BLOCKED' as const, reason: 'SMTP_AUTH_FAILED'};
      }
      if (typeof responseCode === 'number' && responseCode >= 400 && responseCode < 500) {
        return {state: 'RETRYABLE_REJECTION' as const};
      }
      if (typeof responseCode === 'number' && responseCode >= 500 && responseCode < 600) {
        return {state: 'PERMANENT_REJECTION' as const};
      }
      // A network failure can occur after DATA. Do not let the caller blindly resubmit.
      return {state: 'AMBIGUOUS' as const};
    } finally {
      client.close();
    }
  }

  /** Acquire an IMAP folder lease using the database clock and a monotonic fence. */
  static async acquireImapLease(projectId: string, id: string, folder: string) {
    const [lease] = await prisma.$queryRaw<{generation: number; expiresAt: Date}[]>`
      INSERT INTO email_account_sync_states
        (id, "emailAccountId", folder, "leaseExpiresAt", "leaseGeneration", "updatedAt")
      SELECT gen_random_uuid()::text, a.id, ${folder}, clock_timestamp() + interval '60 seconds', 1, clock_timestamp()
      FROM email_accounts a
      JOIN projects p ON p.id = a."projectId"
      WHERE a.id = ${id} AND a."projectId" = ${projectId} AND NOT p.disabled
        AND a.status = 'ACTIVE' AND a."inboundEnabled" AND a."imapVerifiedAt" IS NOT NULL
        AND a."imapCredentialCiphertext" IS NOT NULL
        AND COALESCE(a."imapConfig"->'folders', '["INBOX"]'::jsonb) @> jsonb_build_array(${folder}::text)
      FOR SHARE OF a
      ON CONFLICT ("emailAccountId", folder) DO UPDATE
        SET "leaseExpiresAt" = clock_timestamp() + interval '60 seconds',
            "leaseGeneration" = email_account_sync_states."leaseGeneration" + 1,
            "updatedAt" = clock_timestamp()
        WHERE email_account_sync_states."leaseExpiresAt" IS NULL
          OR email_account_sync_states."leaseExpiresAt" <= clock_timestamp()
      RETURNING "leaseGeneration" AS generation, "leaseExpiresAt" AS "expiresAt"
    `;
    return lease ?? null;
  }

  /** An expired or replaced generation cannot be renewed or released by its former owner. */
  static async renewImapLease(projectId: string, id: string, folder: string, generation: number) {
    const [lease] = await prisma.$queryRaw<{expiresAt: Date}[]>`
      UPDATE email_account_sync_states AS s
      SET "leaseExpiresAt" = clock_timestamp() + interval '60 seconds', "updatedAt" = clock_timestamp()
      FROM email_accounts a JOIN projects p ON p.id = a."projectId"
      WHERE s."emailAccountId" = a.id AND a.id = ${id} AND a."projectId" = ${projectId} AND NOT p.disabled
        AND a.status = 'ACTIVE' AND a."inboundEnabled" AND a."imapVerifiedAt" IS NOT NULL
        AND a."imapCredentialCiphertext" IS NOT NULL
        AND COALESCE(a."imapConfig"->'folders', '["INBOX"]'::jsonb) @> jsonb_build_array(${folder}::text)
        AND s.folder = ${folder} AND s."leaseGeneration" = ${generation}
        AND s."leaseExpiresAt" > clock_timestamp()
      RETURNING s."leaseExpiresAt" AS "expiresAt"
    `;
    return lease ?? null;
  }

  static async releaseImapLease(projectId: string, id: string, folder: string, generation: number) {
    const count = await prisma.$executeRaw`
      UPDATE email_account_sync_states AS s
      SET "leaseExpiresAt" = NULL, "updatedAt" = clock_timestamp()
      FROM email_accounts a
      WHERE s."emailAccountId" = a.id AND a.id = ${id} AND a."projectId" = ${projectId}
        AND s.folder = ${folder} AND s."leaseGeneration" = ${generation}
        AND s."leaseExpiresAt" > clock_timestamp()
    `;
    return count === 1;
  }

  /** Observe one bounded IDLE slice. Release the folder lease before any queue handoff. */
  static async observeImapFolder(projectId: string, accountId: string, folder: string, signal: AbortSignal) {
    if (signal.aborted) return false;
    const lease = await this.acquireImapLease(projectId, accountId, folder);
    if (!lease) return false;
    let client: ImapFlow | undefined;
    let deadline: ReturnType<typeof setTimeout> | undefined;
    let renewal: ReturnType<typeof setTimeout> | undefined;
    let renewalTask: Promise<void> | undefined;
    let finished = false;
    let wake = () => {};
    try {
      const state = await prisma.emailAccountSyncState.findFirst({
        where: {emailAccountId: accountId, folder, leaseGeneration: lease.generation,
          emailAccount: {projectId, status: 'ACTIVE', inboundEnabled: true}},
        select: {emailAccount: {select: {imapConfig: true, imapCredentialCiphertext: true}}},
      });
      const parsed = EmailAccountSchemas.update.safeParse({imap: state?.emailAccount.imapConfig});
      const config = parsed.success ? parsed.data.imap : undefined;
      const ciphertext = state?.emailAccount.imapCredentialCiphertext;
      if (!config?.folders.includes(folder) || !ciphertext || signal.aborted) return false;
      const host = approvedMailHost('imap', config);
      const secure = config.security === 'TLS';
      const connection = client = new ImapFlow({
        host, port: config.port, secure, doSTARTTLS: !secure, disableAutoIdle: true, logger: false,
        auth: {user: config.username, pass: decryptCredential(ciphertext)},
        tls: {servername: host, rejectUnauthorized: true, minVersion: 'TLSv1.2'},
        connectionTimeout: 5000, greetingTimeout: 5000, socketTimeout: 35000,
      });
      const outcome = new Promise<void>(resolve => { wake = resolve; });
      const closeAndWake = () => { connection.close(); wake(); };
      signal.addEventListener('abort', closeAndWake, {once: true});
      try {
        connection.on('error', wake);
        connection.on('close', wake);
        connection.on('exists', wake);
        connection.on('expunge', wake);
        deadline = setTimeout(closeAndWake, 25000);
        renewal = setTimeout(() => {
          renewalTask = this.renewImapLease(projectId, accountId, folder, lease.generation)
            .then(renewed => { if (!renewed && !finished) closeAndWake(); }, () => { if (!finished) closeAndWake(); });
        }, 10000);
        if (signal.aborted) return false;
        await Promise.race([outcome, (async () => {
          await connection.connect();
          if (finished || signal.aborted) return;
          await connection.mailboxOpen(folder, {readOnly: true});
          if (finished || signal.aborted || !connection.capabilities.has('IDLE')) return;
          await connection.idle();
        })()]);
      } finally {
        signal.removeEventListener('abort', closeAndWake);
      }
      return !signal.aborted;
    } catch {
      throw new Error('IMAP_OBSERVATION_FAILED');
    } finally {
      finished = true;
      clearTimeout(deadline);
      clearTimeout(renewal);
      client?.close();
      await renewalTask;
      await this.releaseImapLease(projectId, accountId, folder, lease.generation);
    }
  }

  /** Read one message without marking it seen. The caller must fence the terminal write. */
  static async fetchImapReceipt(input: {
    projectId: string; accountId: string; folder: string; generation: number; uidValidity: string; uid: bigint;
  }) {
    const {projectId, accountId, folder, generation, uidValidity, uid} = input;
    const lease = await this.renewImapLease(projectId, accountId, folder, generation);
    if (!lease) return {state: 'DEFERRED' as const};
    const state = await prisma.emailAccountSyncState.findFirst({
      where: {emailAccountId: accountId, folder, leaseGeneration: generation, uidValidity,
        emailAccount: {projectId, status: 'ACTIVE', inboundEnabled: true}},
      select: {emailAccount: {select: {imapConfig: true, imapCredentialCiphertext: true}}},
    });
    const parsed = EmailAccountSchemas.update.safeParse({imap: state?.emailAccount.imapConfig});
    const config = parsed.success ? parsed.data.imap : undefined;
    const ciphertext = state?.emailAccount.imapCredentialCiphertext;
    if (!config || !config.folders.includes(folder) || !ciphertext) return {state: 'DEFERRED' as const};
    const limit = 512 * 1024;
    let client: ImapFlow | undefined;
    let deadline: ReturnType<typeof setTimeout> | undefined;
    try {
      const host = approvedMailHost('imap', config);
      const secure = config.security === 'TLS';
      const connection = client = new ImapFlow({
        host, port: config.port, secure, doSTARTTLS: !secure, disableAutoIdle: true, logger: false,
        auth: {user: config.username, pass: decryptCredential(ciphertext)},
        tls: {servername: host, rejectUnauthorized: true, minVersion: 'TLSv1.2'},
        connectionTimeout: 5000, greetingTimeout: 5000, socketTimeout: 10000,
      });
      connection.on('error', () => {});
      return await Promise.race([(async () => {
        await connection.connect();
        const mailbox = await connection.mailboxOpen(folder, {readOnly: true});
        if (String(mailbox.uidValidity) !== uidValidity) return {state: 'DEFERRED' as const};
        const message = await connection.fetchOne(String(uid), {size: true}, {uid: true});
        if (!message || message.uid !== Number(uid) || !Number.isSafeInteger(message.size) || !message.size) {
          return {state: 'DEFERRED' as const};
        }
        if (message.size > limit) return {state: 'QUARANTINED' as const, reason: 'MIME_TOO_LARGE'};
        const {content} = await connection.download(String(uid), undefined, {uid: true, maxBytes: limit + 1});
        if (!content) return {state: 'DEFERRED' as const};
        const chunks: Buffer[] = [];
        let size = 0;
        for await (const chunk of content) {
          const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
          size += bytes.length;
          if (size > limit) return {state: 'QUARANTINED' as const, reason: 'MIME_TOO_LARGE'};
          chunks.push(bytes);
        }
        if (size !== message.size) return {state: 'DEFERRED' as const};
        return {state: 'FETCHED' as const, source: Buffer.concat(chunks, size)};
      })(), new Promise<never>((_, reject) => {
        deadline = setTimeout(() => reject(new Error('IMAP download timed out')), 15000);
      })]);
    } catch {
      throw new Error('IMAP_RECEIPT_FETCH_FAILED');
    } finally {
      clearTimeout(deadline);
      client?.close();
    }
  }

  /** Read at most one bounded UID range. This method never downloads message bodies. */
  static async reconcileImapFolder(projectId: string, accountId: string, folder: string) {
    const lease = await this.acquireImapLease(projectId, accountId, folder);
    if (!lease) return [];
    try {
      const state = await prisma.emailAccountSyncState.findFirst({
        where: {emailAccountId: accountId, folder, leaseGeneration: lease.generation,
          emailAccount: {projectId, status: 'ACTIVE', inboundEnabled: true, imapVerifiedAt: {not: null}}},
        select: {uidValidity: true, lastContiguousProcessedUid: true,
          emailAccount: {select: {imapConfig: true, imapCredentialCiphertext: true}}},
      });
      if (!state) return [];
      const {imapConfig, imapCredentialCiphertext} = state.emailAccount;
      const parsed = EmailAccountSchemas.update.safeParse({imap: imapConfig});
      const config = parsed.success ? parsed.data.imap : undefined;
      if (!config || !config.folders.includes(folder) || !imapCredentialCiphertext) return [];
      const host = approvedMailHost('imap', config);
      const secure = config.security === 'TLS';
      const client = new ImapFlow({
        host, port: config.port, secure, doSTARTTLS: !secure, disableAutoIdle: true, logger: false,
        auth: {user: config.username, pass: decryptCredential(imapCredentialCiphertext)},
        tls: {servername: host, rejectUnauthorized: true, minVersion: 'TLSv1.2'},
        connectionTimeout: 5000, greetingTimeout: 5000, socketTimeout: 10000,
      });
      client.on('error', () => {}); // Keep raw provider errors out of job diagnostics.
      let deadline: ReturnType<typeof setTimeout> | undefined;
      const scan = async () => {
        await client.connect();
        const mailbox = await client.mailboxOpen(folder, {readOnly: true});
        if (mailbox.uidValidity <= 0n || !Number.isSafeInteger(mailbox.uidNext) || mailbox.uidNext < 1) {
          throw new Error('Invalid mailbox UID state');
        }
        const uidValidity = String(mailbox.uidValidity);
        const fromUid = (state.uidValidity === uidValidity ? state.lastContiguousProcessedUid : 0n) + 1n;
        const latest = BigInt(mailbox.uidNext) - 1n;
        if (latest < fromUid) {
          // An empty replacement folder still invalidates the previous epoch.
          return state.uidValidity !== uidValidity ? {uidValidity, fromUid, throughUid: 0n, uids: []} : null;
        }
        const throughUid = latest < fromUid + 499n ? latest : fromUid + 499n;
        // Numeric upper bound avoids the IMAP '*' range inversion when no new UIDs exist.
        const uids = await client.search({uid: `${fromUid}:${throughUid}`}, {uid: true});
        if (!Array.isArray(uids)) throw new Error('IMAP UID enumeration failed');
        return {uidValidity, fromUid, throughUid, uids: uids.map(uid => BigInt(uid))};
      };
      let result: Awaited<ReturnType<typeof scan>>;
      try {
        result = await Promise.race([scan(), new Promise<never>((_, reject) => {
          deadline = setTimeout(() => reject(new Error('IMAP scan timed out')), 15000);
        })]);
      } finally {
        clearTimeout(deadline);
        client.close();
      }
      return result ? (await this.recordImapScan({projectId, accountId, folder, generation: lease.generation, ...result})) ?? [] : [];
    } catch {
      throw new Error('IMAP_RECONCILIATION_FAILED');
    } finally {
      await this.releaseImapLease(projectId, accountId, folder, lease.generation);
    }
  }

  /** Persist one fully enumerated UID range before its receipt IDs are handed to the queue. */
  static async recordImapScan(input: {
    projectId: string; accountId: string; folder: string; generation: number;
    uidValidity: string; fromUid: bigint; throughUid: bigint; uids: readonly bigint[];
  }): Promise<string[] | null> {
    const {projectId, accountId, folder, generation, uidValidity, fromUid, throughUid, uids} = input;
    const maxUid = 4294967295n;
    const emptyEpoch = fromUid === 1n && throughUid === 0n && uids.length === 0;
    if (!/^[1-9]\d{0,9}$/.test(uidValidity) || BigInt(uidValidity) > maxUid || fromUid < 1n ||
      (!emptyEpoch && throughUid < fromUid) || throughUid > maxUid || throughUid - fromUid >= 500n ||
      uids.length > 500 || uids.some(uid => uid < fromUid || uid > throughUid)) {
      throw new Error('Invalid IMAP UID scan range');
    }
    return prisma.$transaction(async tx => {
      // Serialize discovery against lease reassignment and account controls. A range
      // is bounded and its gaps must come from a complete server UID enumeration.
      const [state] = await tx.$queryRaw<{id: string; uidValidity: string | null; cursor: bigint}[]>`
        SELECT s.id, s."uidValidity", s."lastContiguousProcessedUid" AS cursor
        FROM email_account_sync_states s
        JOIN email_accounts a ON a.id = s."emailAccountId"
        JOIN projects p ON p.id = a."projectId"
        WHERE a.id = ${accountId} AND a."projectId" = ${projectId} AND NOT p.disabled
          AND a.status = 'ACTIVE' AND a."inboundEnabled" AND a."imapVerifiedAt" IS NOT NULL
          AND s.folder = ${folder} AND s."leaseGeneration" = ${generation}
          AND s."leaseExpiresAt" > clock_timestamp()
        FOR SHARE OF a, p FOR UPDATE OF s
      `;
      if (!state) return null;
      const sameEpoch = state.uidValidity === uidValidity;
      const cursor = sameEpoch ? state.cursor : 0n;
      if ((emptyEpoch && sameEpoch) || fromUid !== cursor + 1n) return null;

      const key = {emailAccountId: accountId, folder, uidValidity};
      const observed = [...new Set(uids)];
      if (observed.length) {
        await tx.inboundMessageReceipt.createMany({data: observed.map(uid => ({...key, uid})), skipDuplicates: true});
      }
      // A previously discovered message may have been expunged before processing.
      // A complete enumeration of this range is evidence of absence, unlike a
      // fetch timeout. Keep the receipt for diagnostics; don't strand the cursor.
      await tx.inboundMessageReceipt.updateMany({
        where: {...key, status: 'DISCOVERED', uid: {gte: fromUid, lte: throughUid, notIn: observed}},
        data: {status: 'QUARANTINED', errorCategory: 'UID_NO_LONGER_PRESENT'},
      });
      const pending = await tx.inboundMessageReceipt.findMany({
        where: {...key, uid: {gte: fromUid, lte: throughUid}, status: {in: ['DISCOVERED', 'PROCESSING']}},
        orderBy: {uid: 'asc'}, select: {id: true, uid: true, status: true},
      });
      const advanced = pending[0] ? pending[0].uid - 1n : throughUid;
      const count = await tx.$executeRaw`
        UPDATE email_account_sync_states SET "uidValidity" = ${uidValidity},
          "lastContiguousProcessedUid" = ${advanced}, "lastSuccessfulScanAt" = clock_timestamp(),
          "updatedAt" = clock_timestamp()
        WHERE id = ${state.id} AND "leaseGeneration" = ${generation}
          AND "leaseExpiresAt" > clock_timestamp()
      `;
      if (!count) throw new Error('IMAP lease expired during discovery');
      return pending.filter(receipt => receipt.status === 'DISCOVERED').map(receipt => receipt.id);
    });
  }

  /** Recover explicit replays behind the discovery checkpoint as well as lost queue writes. */
  static async findImapReplayReceipts(projectId: string, accountId: string, folder: string) {
    const sync = await prisma.emailAccountSyncState.findFirst({
      where: {emailAccountId: accountId, folder, emailAccount: {projectId, status: 'ACTIVE', inboundEnabled: true,
        imapVerifiedAt: {not: null}, project: {disabled: false}}},
      select: {uidValidity: true, lastContiguousProcessedUid: true},
    });
    if (!sync?.uidValidity || sync.lastContiguousProcessedUid < 1n) return [];
    const rows = await prisma.inboundMessageReceipt.findMany({
      where: {emailAccountId: accountId, folder, uidValidity: sync.uidValidity, uid: {lte: sync.lastContiguousProcessedUid},
        status: 'DISCOVERED'}, orderBy: {uid: 'asc'}, take: 50, select: {id: true},
    });
    return rows.map(row => row.id);
  }

  /** Mark a quarantined receipt for rediscovery and audit the change atomically. */
  static async requestImapReplay(projectId: string, accountId: string, receiptId: string, actorUserId: string | null) {
    return prisma.$transaction(async tx => {
      const [receipt] = await tx.$queryRaw<{id: string}[]>`
        SELECT r.id FROM inbound_message_receipts r
        JOIN email_accounts a ON a.id = r."emailAccountId"
        JOIN projects p ON p.id = a."projectId"
        JOIN email_account_sync_states s ON s."emailAccountId" = a.id AND s.folder = r.folder AND s."uidValidity" = r."uidValidity"
        WHERE a.id = ${accountId} AND a."projectId" = ${projectId} AND a.status = 'ACTIVE' AND a."inboundEnabled"
          AND a."imapVerifiedAt" IS NOT NULL AND NOT p.disabled
          AND r.id = ${receiptId} AND r.status = 'QUARANTINED' AND r."emailId" IS NULL
          AND r."errorCategory" IS DISTINCT FROM 'UID_NO_LONGER_PRESENT'
        FOR SHARE OF a, p FOR UPDATE OF s, r
      `;
      if (!receipt) throw new NotAllowed('Receipt is not eligible for replay');
      await tx.inboundMessageReceipt.update({where: {id: receiptId}, data: {status: 'DISCOVERED', retryCount: 0, errorCategory: null}});
      await tx.event.create({data: {projectId, name: 'email.inbound.replay-requested', data: {accountId, receiptId, actorUserId}}});
      return {receiptId, status: 'DISCOVERED' as const};
    });
  }

  static async remove(projectId: string, id: string) {
    // A physical delete nulls queued Email.emailAccountId and could route a
    // previously attributed message through legacy SES. Retain attribution.
    await prisma.$transaction(async tx => {
      const result = await tx.emailAccount.updateMany({
        where: {id, projectId},
        data: {
          status: 'PAUSED', statusReason: 'ACCOUNT_REMOVED', inboundEnabled: false,
          smtpCredentialCiphertext: null, smtpCredentialKeyVersion: null, smtpVerifiedAt: null, smtpAuthorizedAt: null,
          imapCredentialCiphertext: null, imapCredentialKeyVersion: null, imapVerifiedAt: null,
        },
      });
      if (!result.count) throw new NotFound('Email account');
      await tx.emailAccountSyncState.updateMany({where: {emailAccountId: id, leaseExpiresAt: {not: null}}, data: {leaseExpiresAt: null}});
    });
  }
}
