import {EmailAccountSchemas} from '@plunk/shared';

import {prisma} from '../database/prisma.js';
import {NotFound} from '../exceptions/index.js';

const SAMPLE_LIMIT = 100;
const RECENT_MS = 60 * 60 * 1000;
const ageSeconds = (now: number, date?: Date | null) => date == null ? null : Math.max(0, Math.floor((now - date.getTime()) / 1000));

/** Project-admin snapshot. Never query message content or return free-form stored values. */
export async function getMailboxDiagnostics(projectId: string, accountId: string) {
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
