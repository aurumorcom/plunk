import type {Prisma, WorkflowAgentOutcome, WorkflowStepExecution} from '@plunk/db';
import {randomUUID} from 'node:crypto';
import {ColdWorkflowSendSchema, renderTemplate, type ColdWorkflowSend} from '@plunk/shared';
import signale from 'signale';

import {AGENTS_ENABLED, DASHBOARD_URI} from '../app/constants.js';
import {prisma} from '../database/prisma.js';
import {HttpException, NotAllowed} from '../exceptions/index.js';
import {AgentService, type AgentCallback, type AgentContent, type AgentEndpoint, type WorkflowAgentInvocation} from './AgentService.js';
import {QueueService} from './QueueService.js';

const MINUTE = 60_000;
const POLL = 5 * MINUTE;
const MAX_TRIGGER_ATTEMPTS = 3;
const TRIGGER_LEASE_MS = 15_000; // Longer than the 10s egress request deadline.
const agentErrors = {FAILED: 'AGENT_GENERATION_FAILED', TIMED_OUT: 'AGENT_CALLBACK_TIMEOUT',
  TRIGGER_FAILED: 'AGENT_TRIGGER_FAILED', CANCELLED: 'AGENT_CANCELLED'} as const;

type TriggerClaim = {visit: WorkflowStepExecution; agent: AgentEndpoint; projectId: string};
const agentContent = (raw: unknown): AgentContent | null => {
  const {subject, body} = object(raw);
  return typeof subject === 'string' && typeof body === 'string' ? {subject, body} : null;
};
const ACTIVE = {in: ['RUNNING', 'WAITING'] as const};
const active = () => ({in: [...ACTIVE.in]});
const object = (value: unknown): Record<string, unknown> =>
  value && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, unknown> : {};

export function isColdWorkflowConfig(config: unknown) {
  // Do not let a malformed/unsupported delivery object fall back to the legacy path.
  return Object.hasOwn(object(config), 'delivery') || Object.hasOwn(object(config), 'version');
}

function timezoneFormatter(timeZone: string) {
  if (/^[+-]/.test(timeZone)) throw new RangeError('Expected an IANA timezone');
  return new Intl.DateTimeFormat('en-US', {timeZone, weekday: 'short', hour: 'numeric', minute: 'numeric', hourCycle: 'h23'});
}

/** Find a contiguous UTC interval whose wall-clock minutes all fall inside the contact's window. */
export function coldSendWindow(delivery: ColdWorkflowSend['delivery'], data: unknown, earliest: Date) {
  const value = delivery.timezoneKey ? object(data)[delivery.timezoneKey] : undefined;
  let formatter: Intl.DateTimeFormat;
  try {
    formatter = timezoneFormatter(typeof value === 'string' ? value : delivery.fallbackTimezone);
  } catch {
    formatter = timezoneFormatter(delivery.fallbackTimezone);
  }
  const allowed = (ms: number) => {
    const parts = formatter.formatToParts(ms);
    const valueFor = (type: Intl.DateTimeFormatPartTypes) => parts.find(part => part.type === type)?.value;
    const day = ['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun'].indexOf(valueFor('weekday') ?? '') + 1;
    const minute = Number(valueFor('hour')) * 60 + Number(valueFor('minute'));
    return delivery.weekdays.includes(day) && minute >= delivery.startMinute && minute < delivery.endMinute;
  };
  const floor = Math.floor(earliest.getTime() / MINUTE) * MINUTE;
  // Walk real time: nonexistent minutes never open a window; repeated minutes can open it twice.
  for (let start = floor; start < floor + 15 * 1440 * MINUTE; start += MINUTE) {
    if (!allowed(start)) continue;
    let end = start + MINUTE;
    while (end < start + 1440 * MINUTE && allowed(end)) end += MINUTE;
    return {scheduledFor: new Date(Math.max(start, earliest.getTime())), smtpWindowClosesAt: new Date(end)};
  }
  return null;
}

export class ColdWorkflowService {
  static async validateReferences(db: Prisma.TransactionClient, projectId: string, type: string, raw: unknown,
    templateId?: string | null, agentColumnId?: string | null) {
    if (!isColdWorkflowConfig(raw)) return null;
    const parsed = ColdWorkflowSendSchema.safeParse(raw);
    if (type !== 'SEND_EMAIL' || !parsed.success || agentColumnId ||
      (templateId && (parsed.data.content.mode !== 'TEMPLATE' || templateId !== parsed.data.content.templateId))) {
      throw new HttpException(400, 'INVALID_COLD_WORKFLOW_CONFIG');
    }
    const config = parsed.data;
    const {content} = config;
    const agent = content.mode === 'AGENT' ? await db.agent.findFirst({where: {id: content.agentId, projectId},
      select: {id: true, timeoutSeconds: true, updatedAt: true}}) : null;
    if (content.mode === 'AGENT' && !agent) throw new HttpException(400, 'INVALID_COLD_AGENT');
    const reference = content.mode === 'TEMPLATE' ? content.templateId :
      content.fallback.mode === 'TEMPLATE' ? content.fallback.templateId : null;
    const template = reference ? await db.template.findFirst({where: {id: reference, projectId, type: 'COLD'}}) : null;
    if (reference && !template) throw new HttpException(400, content.mode === 'AGENT' ? 'INVALID_COLD_AGENT_FALLBACK' : 'INVALID_COLD_TEMPLATE');
    const ids = this.accountIds(config);
    if (ids && await db.emailAccount.count({where: {id: {in: ids}, projectId,
      domain: {projectId}, user: {memberships: {some: {projectId}}}}}) !== new Set(ids).size) {
      throw new HttpException(400, 'INVALID_COLD_SENDER_REFERENCE');
    }
    return {config, template, agent};
  }

  private static accountIds(config: ColdWorkflowSend) {
    return config.sender.mode === 'FIXED' ? [config.sender.emailAccountId] : config.sender.emailAccountIds;
  }

  private static async selectAccount(tx: Prisma.TransactionClient, projectId: string, run: {
    coldSenderBound: boolean; emailAccountId: string | null; contact: {userId: string | null};
  }, config: ColdWorkflowSend) {
    const ids = this.accountIds(config);
    if (run.coldSenderBound && !run.emailAccountId) return {reason: 'STICKY_SENDER_REMOVED'} as const;
    if (run.emailAccountId && ids && !ids.includes(run.emailAccountId)) return {reason: 'STICKY_SENDER_CONFLICT'} as const;
    const owner = run.contact.userId && await tx.membership.findUnique({
      where: {userId_projectId: {userId: run.contact.userId, projectId}}, select: {userId: true},
    });
    const accounts = await tx.emailAccount.findMany({where: {projectId,
      id: run.emailAccountId ?? (ids ? {in: ids} : undefined), userId: owner ? owner.userId : undefined,
      status: 'ACTIVE', smtpVerifiedAt: {not: null}, smtpAuthorizedAt: {not: null}, smtpCredentialCiphertext: {not: null},
      OR: [{inboundEnabled: false}, {imapVerifiedAt: {not: null}}],
      domain: {projectId, verified: true, accountSmtpPausedAt: null}, user: {memberships: {some: {projectId}}},
    }, include: {domain: {select: {domain: true}}}, orderBy: {id: 'asc'}});
    const eligible = accounts.filter(account => account.from.split('@').pop() === account.domain.domain.toLowerCase());
    if (!eligible.length) return {reason: run.emailAccountId ? 'STICKY_SENDER_UNAVAILABLE' : 'NO_ELIGIBLE_SENDER'} as const;
    if (run.emailAccountId || config.sender.mode === 'FIXED') return {account: eligible[0]!};
    const now = new Date();
    const utcDay = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate()));
    const usage = await tx.email.groupBy({by: ['emailAccountId'], where: {projectId,
      emailAccountId: {in: eligible.map(account => account.id)}, OR: [
        {sentAt: {gte: utcDay}}, {status: 'SENDING'}, {smtpOutcome: 'CLOSED_UNKNOWN', smtpSubmissionStartedAt: {gte: utcDay}},
        {status: 'SCHEDULED', scheduledFor: {gte: utcDay, lt: new Date(utcDay.getTime() + 1440 * MINUTE)}},
      ]}, _count: {_all: true}});
    const counts = new Map(usage.map(entry => [entry.emailAccountId, entry._count._all]));
    eligible.sort((a, b) => (counts.get(a.id) ?? 0) - (counts.get(b.id) ?? 0));
    return {account: eligible.find(account => (counts.get(account.id) ?? 0) < (account.dailyLimit ?? 40)) ?? eligible[0]!};
  }

  static async lockRun(tx: Prisma.TransactionClient, id: string) {
    await tx.$queryRaw`SELECT id FROM workflow_executions WHERE id = ${id} FOR UPDATE`;
  }

  /** The caller holds the run lock (including run UPDATEs by bulk cancel and reply-stop). */
  static async stopAgentWaits(tx: Prisma.TransactionClient, executionIds: string[], reason: string, now = new Date()) {
    await tx.workflowStepExecution.updateMany({where: {executionId: {in: executionIds}, status: 'WAITING',
      agentDefinitionId: {not: null}, callbackTerminalAt: null}, data: {agentOutcome: 'CANCELLED',
      callbackTerminalAt: now, agentNextAttemptAt: null, status: 'SKIPPED', completedAt: now, error: reason}});
  }

  private static async settleAgent(tx: Prisma.TransactionClient, id: string, outcome: WorkflowAgentOutcome, now: Date,
    callback?: {payload: AgentCallback; content: AgentContent | null}) {
    await tx.workflowStepExecution.update({where: {id}, data: {agentOutcome: outcome, callbackTerminalAt: now,
      agentNextAttemptAt: null, error: outcome === 'GENERATED' ? null : agentErrors[outcome],
      ...(callback ? {callbackEventId: callback.payload.eventId, callbackIdempotencyKey: callback.payload.idempotencyKey,
        agentResult: callback.content ?? undefined} : {})}});
  }

  static async acceptAgentCallback(target: Pick<WorkflowStepExecution, 'id' | 'executionId'>, hash: string,
    payload: AgentCallback, content: AgentContent | null) {
    const result = await prisma.$transaction(async tx => {
      await this.lockRun(tx, target.executionId);
      const visit = await tx.workflowStepExecution.findUnique({where: {id: target.id, callbackTokenHash: hash}, include: {
        execution: {include: {workflow: {include: {project: true}}, contact: {select: {projectId: true}}}},
      }});
      if (!visit || payload.idempotencyKey !== visit.id) throw new NotAllowed('Callback invocation mismatch');
      const outcome = payload.type === 'completed' ? 'GENERATED' : payload.type === 'cancelled' ? 'CANCELLED' : 'FAILED';
      if (visit.callbackTerminalAt) {
        const original = agentContent(visit.agentResult);
        if (visit.callbackExpiresAt && Date.now() <= visit.callbackExpiresAt.getTime() + 5 * MINUTE &&
          visit.callbackEventId === payload.eventId && visit.callbackIdempotencyKey === payload.idempotencyKey &&
          visit.agentOutcome === outcome && original?.subject === content?.subject && original?.body === content?.body) {
          return {duplicate: true} as const;
        }
        throw new NotAllowed('Conflicting callback for terminal execution');
      }
      const run = visit.execution;
      const now = new Date();
      if (!visit.callbackExpiresAt || visit.callbackExpiresAt <= now || !visit.agentTriggerAttempts || visit.status !== 'WAITING' ||
        run.currentStepId !== visit.stepId || !ACTIVE.in.some(status => status === run.status) || run.workflow.project.disabled ||
        run.contact.projectId !== run.workflow.projectId) throw new NotAllowed('Callback execution expired or inactive');
      await this.settleAgent(tx, visit.id, outcome, now, {payload, content});
      await tx.workflowExecution.update({where: {id: run.id}, data: {coldNextActionAt: now, coldDeferReason: 'AGENT_RESULT_COMMITTED'}});
      return {duplicate: false, stepId: visit.stepId, paused: !!run.coldPausedAt} as const;
    });
    if (result.duplicate) return {acknowledged: true, duplicate: true};
    if (!result.paused) void this.queueAgentWake(target.executionId, result.stepId, target.id);
    return {acknowledged: true};
  }

  private static async queueAgentWake(executionId: string, stepId: string, visitId: string) {
    try {
      await QueueService.queueWorkflowStep(executionId, stepId, undefined, `workflow-agent-${visitId}`);
    } catch {
      signale.warn(`[COLD-WORKFLOW] Agent result persisted for ${visitId}; sweep will recover queue handoff`);
    }
  }

  private static async triggerAgent(executionId: string, stepId: string, {visit, agent, projectId}: TriggerClaim) {
    const {token, hash} = AgentService.callbackCredential('workflow', projectId, visit.id);
    const {context} = visit.agentInvocation as unknown as {context: WorkflowAgentInvocation};
    const remaining = Math.min(visit.callbackExpiresAt?.getTime() ?? 0, visit.agentNextAttemptAt?.getTime() ?? 0) - Date.now();
    if (remaining <= 0) return; // A suspended worker must not post after its durable attempt lease expires.
    const result = hash === visit.callbackTokenHash ? await AgentService.postInvocation(agent, {
      idempotencyKey: visit.id, token, timeoutMs: Math.min(10_000, remaining), context,
      metadata: {stepExecutionId: visit.id, contactId: context.contact.id, senderEmail: context.emailAccount.from},
    }) : 'REJECTED';
    const wake = await prisma.$transaction(async tx => {
      await this.lockRun(tx, executionId);
      const current = await tx.workflowStepExecution.findFirst({where: {id: visit.id, status: 'WAITING',
        callbackTerminalAt: null, agentTriggerAttempts: visit.agentTriggerAttempts, execution: {currentStepId: stepId, status: active()}}});
      if (!current?.callbackExpiresAt) return false;
      const now = new Date();
      const outcome = now >= current.callbackExpiresAt ? 'TIMED_OUT' :
        result === 'REJECTED' || (result === 'RETRY' && current.agentTriggerAttempts >= MAX_TRIGGER_ATTEMPTS) ? 'TRIGGER_FAILED' : null;
      let next = current.callbackExpiresAt;
      if (outcome) {
        await this.settleAgent(tx, current.id, outcome, now);
        next = now;
      } else if (result === 'ACCEPTED') {
        await tx.workflowStepExecution.update({where: {id: current.id}, data: {agentTriggerAcceptedAt: now, agentNextAttemptAt: null}});
      } else {
        next = new Date(Math.min(next.getTime(), now.getTime() + TRIGGER_LEASE_MS * current.agentTriggerAttempts));
        await tx.workflowStepExecution.update({where: {id: current.id}, data: {agentNextAttemptAt: next, error: 'AGENT_TRIGGER_RETRY'}});
      }
      await tx.workflowExecution.update({where: {id: executionId}, data: {coldNextActionAt: next,
        coldDeferReason: outcome ? 'AGENT_RESULT_COMMITTED' : result === 'ACCEPTED' ? 'AGENT_CALLBACK_PENDING' : 'AGENT_TRIGGER_RETRY'}});
      return !!outcome;
    });
    if (wake) await this.queueAgentWake(executionId, stepId, visit.id);
  }

  /** One persisted touch per cold node visit. The run lock serializes duplicate jobs, controls and reply-stop. */
  static async tick(executionId: string, stepId: string, next: (result: {emailId: string; sentAt: Date}) => string | null) {
    const action = await prisma.$transaction<{stepId?: string; trigger?: TriggerClaim; emailId?: string; scheduledFor?: Date} | void>(async tx => {
      await this.lockRun(tx, executionId);
      const run = await tx.workflowExecution.findFirst({where: {id: executionId, currentStepId: stepId,
        status: active(), coldPausedAt: null}, include: {contact: true, workflow: {include: {project: true}}, currentStep: true}});
      if (!run?.currentStep || run.currentStep.workflowId !== run.workflowId) return;
      const step = run.currentStep;
      const projectId = run.workflow.projectId;
      const now = new Date();
      if (run.coldNextActionAt && run.coldNextActionAt > now) return;
      const previous = await tx.workflowStepExecution.findFirst({where: {executionId, stepId, status: 'WAITING'},
        include: {emails: {where: {requiresAccountSmtp: true, sourceType: 'WORKFLOW'}, take: 1}}, orderBy: {createdAt: 'desc'}});
      const email = previous?.emails[0];
      const update = (data: Prisma.WorkflowExecutionUncheckedUpdateInput) => tx.workflowExecution.update({where: {id: executionId}, data});
      const defer = (reason: string | null, at = new Date(now.getTime() + POLL)) =>
        update({status: 'WAITING', coldNextActionAt: at, coldDeferReason: reason});
      const fail = async (reason: string) => {
        if (previous?.agentDefinitionId && !previous.callbackTerminalAt) {
          await this.settleAgent(tx, previous.id, 'CANCELLED', now);
        }
        if (previous) await tx.workflowStepExecution.update({where: {id: previous.id}, data: {status: 'FAILED', completedAt: now, error: reason}});
        if (email) await tx.email.updateMany({where: {id: email.id, status: {in: ['PENDING', 'SCHEDULED']}},
          data: {status: 'CANCELLED', error: reason}});
        await update({status: 'FAILED', completedAt: now, exitReason: reason, coldNextActionAt: null, coldDeferReason: null});
      };
      if (run.contact.projectId !== projectId) return void await fail('INVALID_COLD_CONTACT');
      if (email && (email.projectId !== projectId || email.contactId !== run.contactId || email.workflowExecutionId !== run.id)) {
        return void await fail('INVALID_COLD_EMAIL_CONTEXT');
      }
      if (previous?.agentDefinitionId && !previous.callbackTerminalAt && previous.callbackExpiresAt && previous.callbackExpiresAt <= now) {
        await this.settleAgent(tx, previous.id, 'TIMED_OUT', now);
        previous.agentOutcome = 'TIMED_OUT';
        previous.callbackTerminalAt = now;
      }
      if (run.workflow.project.disabled) return void await defer('PROJECT_DISABLED');
      if (!run.workflow.enabled) return void await defer('WORKFLOW_DISABLED');
      let validated;
      try {
        validated = await this.validateReferences(tx, projectId, step.type, step.config, step.templateId, step.agentId);
      } catch (error) {
        if (!(error instanceof HttpException)) throw error;
        return void await fail(error.message);
      }
      if (!validated) return void await fail('INVALID_COLD_WORKFLOW_CONFIG');
      const {config, template, agent} = validated;
      if (previous && previous.agentDefinitionId !== (agent?.id ?? null)) return void await fail('COLD_CONTENT_MODE_CHANGED');
      if (previous?.agentDefinitionId) {
        const fallbackId = object(previous.agentFallback).templateId ?? null;
        if (fallbackId !== (template?.id ?? null)) return void await fail('COLD_AGENT_FALLBACK_CHANGED');
      }
      if (email && previous && email.status === 'SENT' && email.sentAt && email.smtpOutcome === 'ACCEPTED_BY_SMTP') {
        const result = {emailId: email.id, sentAt: email.sentAt};
        const nextStepId = next(result);
        await tx.workflowStepExecution.update({where: {id: previous.id}, data: {status: 'COMPLETED', completedAt: now,
          output: {...result, sentAt: result.sentAt.toISOString(), smtpOutcome: email.smtpOutcome}}});
        await update({status: nextStepId ? 'RUNNING' : 'COMPLETED', currentStepId: nextStepId,
          completedAt: nextStepId ? null : now, coldNextActionAt: nextStepId ? now : null, coldDeferReason: null});
        return nextStepId ? {stepId: nextStepId} : undefined;
      }
      if (email?.status === 'SENDING') return void await defer(email.smtpOutcome === 'AMBIGUOUS' ? 'SMTP_AMBIGUOUS_HELD' : null);
      if (email && !['PENDING', 'SCHEDULED'].includes(email.status)) return void await fail(email.error ?? 'SMTP_TOUCH_FAILED');
      if (!run.contact.subscribed || await tx.email.findFirst({where: {projectId, contactId: run.contactId,
        OR: [{bouncedAt: {not: null}}, {complainedAt: {not: null}}]}, select: {id: true}})) {
        return void await fail('RECIPIENT_INELIGIBLE');
      }
      const selection = await this.selectAccount(tx, projectId, run, config);
      if (!selection.account) return void await defer(selection.reason);
      const account = selection.account;
      const data = object(run.contact.data);
      const event = object(run.context);
      const variables = {...data, ...event, id: run.contactId, email: run.contact.email, data, event,
        unsubscribeUrl: `${DASHBOARD_URI}/unsubscribe/${run.contactId}`,
        subscribeUrl: `${DASHBOARD_URI}/subscribe/${run.contactId}`, manageUrl: `${DASHBOARD_URI}/manage/${run.contactId}`};
      const render = (source: {subject: string; body: string}) => ({
        subject: renderTemplate(source.subject, variables), body: renderTemplate(source.body, variables),
      });
      let visit = previous;
      let content: AgentContent | null = null;
      let templateId = template?.id ?? null;
      if (agent) {
        if (!visit) {
          const owner = await tx.user.findUniqueOrThrow({where: {id: account.userId}, select: {email: true}});
          const context: WorkflowAgentInvocation = {contact: {id: run.contactId, email: run.contact.email},
            sender: {email: account.from, name: account.fromName ?? account.from, ownerEmail: owner.email},
            emailAccount: {emailAccountId: account.id, from: account.from, fromName: account.fromName, replyTo: account.replyTo},
            sequence: {workflowId: run.workflowId, executionId, stepId}};
          const id = randomUUID();
          const {hash} = AgentService.callbackCredential('workflow', projectId, id);
          let fallback;
          try {
            const rendered = template && render(template);
            fallback = rendered && template ? {templateId: template.id, ...AgentService.validateContent(rendered.subject, rendered.body)} : undefined;
          } catch (error) {
            if (!(error instanceof NotAllowed)) throw error;
            return void await fail('INVALID_COLD_AGENT_FALLBACK_OUTPUT');
          }
          await tx.workflowStepExecution.create({data: {id, executionId, stepId, status: 'WAITING', startedAt: now,
            agentDefinitionId: agent.id, agentFallback: fallback, agentInvocation: {context, agentUpdatedAt: agent.updatedAt.toISOString()},
            callbackTokenHash: hash, callbackExpiresAt: new Date(now.getTime() + agent.timeoutSeconds * 1000), agentNextAttemptAt: now}});
          await update({emailAccountId: account.id, coldSenderBound: true, status: 'WAITING', coldNextActionAt: now,
            coldDeferReason: 'AGENT_TRIGGER_PENDING'});
          return {stepId};
        }
        const invocation = object(visit.agentInvocation);
        const snapshot = invocation.context as WorkflowAgentInvocation | undefined;
        if (snapshot?.contact?.id !== run.contactId || snapshot?.contact?.email !== run.contact.email ||
          snapshot.emailAccount?.emailAccountId !== account.id || snapshot.emailAccount.from !== account.from ||
          snapshot.emailAccount.replyTo !== account.replyTo) return void await fail('COLD_AGENT_CONTEXT_CHANGED');
        let outcome = visit.agentOutcome;
        if (!outcome) {
          const deadline = visit.callbackExpiresAt;
          if (!deadline || now >= deadline) outcome = 'TIMED_OUT';
          else if (!AGENTS_ENABLED || invocation.agentUpdatedAt !== agent.updatedAt.toISOString()) outcome = 'TRIGGER_FAILED';
          else if (visit.agentTriggerAcceptedAt) return void await defer('AGENT_CALLBACK_PENDING', deadline);
          else if (visit.agentNextAttemptAt && visit.agentNextAttemptAt > now) {
            return void await defer('AGENT_TRIGGER_PENDING', visit.agentNextAttemptAt);
          } else if (visit.agentTriggerAttempts >= MAX_TRIGGER_ATTEMPTS) outcome = 'TRIGGER_FAILED';
          else {
            const definition = await tx.agent.findFirst({where: {id: agent.id, projectId, updatedAt: agent.updatedAt},
              select: {id: true, projectId: true, url: true, headers: true}});
            if (!definition) outcome = 'TRIGGER_FAILED';
            else {
              const at = new Date(Math.min(deadline.getTime(), now.getTime() + TRIGGER_LEASE_MS));
              const claimed = await tx.workflowStepExecution.update({where: {id: visit.id}, data: {
                agentTriggerAttempts: {increment: 1}, agentNextAttemptAt: at}});
              await defer('AGENT_TRIGGER_IN_FLIGHT', at);
              return {trigger: {visit: claimed, agent: definition, projectId}};
            }
          }
          await this.settleAgent(tx, visit.id, outcome, now);
        }
        content = agentContent(outcome === 'GENERATED' ? visit.agentResult : visit.agentFallback);
        if (!content) return void await fail(outcome === 'GENERATED' ? 'INVALID_COLD_AGENT_RESULT' : agentErrors[outcome]);
        if (outcome === 'GENERATED') templateId = null;
      }
      if (email && (email.emailAccountId !== account.id || email.templateId !== templateId || email.agentId !== (agent?.id ?? null) ||
        email.from !== account.from || email.replyTo !== account.replyTo ||
        (content && (email.subject !== content.subject || email.body !== content.body)))) return void await fail('COLD_TOUCH_SNAPSHOT_MISMATCH');
      const prior = await tx.email.findFirst({where: {projectId, workflowExecutionId: run.id, contactId: run.contactId,
        emailAccountId: account.id, smtpOutcome: 'ACCEPTED_BY_SMTP', sentAt: {not: null}}, orderBy: {sentAt: 'desc'}, select: {sentAt: true}});
      const earliest = new Date(Math.max(now.getTime(), email?.scheduledFor?.getTime() ?? 0,
        prior?.sentAt ? prior.sentAt.getTime() + config.delivery.minimumGapMinutes * MINUTE : 0));
      const window = coldSendWindow(config.delivery, run.contact.data, earliest);
      if (!window) return void await defer('NO_CONTACT_SEND_WINDOW');
      const scheduled = window.scheduledFor > now;
      // Do not rewrite a due row on each replay: a concurrent dispatch may already have claimed it.
      if (email) {
        if (scheduled || !email.smtpWindowClosesAt || email.smtpWindowClosesAt <= now) {
          await tx.email.updateMany({where: {id: email.id, status: {in: ['PENDING', 'SCHEDULED']}}, data: window});
        }
        await defer(scheduled ? 'CONTACT_SEND_WINDOW' : null, scheduled ? window.scheduledFor : undefined);
        return {emailId: email.id, scheduledFor: window.scheduledFor};
      }
      content ??= template && render(template);
      if (!content) return void await fail('INVALID_COLD_WORKFLOW_CONFIG');
      const {subject, body} = content;
      if (!subject.trim() || subject.length > 998 || /[\u0000-\u001f\u007f]/.test(subject) || !body.trim()) {
        return void await fail('INVALID_COLD_TEMPLATE_OUTPUT');
      }
      visit ??= {...await tx.workflowStepExecution.create({data: {executionId, stepId, status: 'WAITING', startedAt: now}}), emails: []};
      const touch = await tx.email.create({data: {projectId, contactId: run.contactId, workflowExecutionId: executionId,
        workflowStepExecutionId: visit.id, templateId, agentId: agent?.id, sourceType: 'WORKFLOW', requiresAccountSmtp: true,
        emailAccountId: account.id, from: account.from, fromName: account.fromName, replyTo: account.replyTo,
        subject, body, status: 'SCHEDULED', ...window}});
      await update({emailAccountId: account.id, coldSenderBound: true, status: 'WAITING',
        coldNextActionAt: scheduled ? window.scheduledFor : new Date(now.getTime() + POLL),
        coldDeferReason: scheduled ? 'CONTACT_SEND_WINDOW' : null});
      return {emailId: touch.id, scheduledFor: window.scheduledFor};
    });
    if (action?.trigger) await this.triggerAgent(executionId, stepId, action.trigger);
    if (action?.emailId && action.scheduledFor) {
      await QueueService.queueColdWorkflowEmail(action.emailId, action.scheduledFor).catch(() => {
        signale.warn(`[COLD-WORKFLOW] Schedule persisted for ${action.emailId}; sweep will recover queue handoff`);
      });
    }
    return action?.stepId;
  }

  static async scheduleDelay(executionId: string, stepId: string, nextStepId: string, delayMs: number) {
    await prisma.$transaction(async tx => {
      await this.lockRun(tx, executionId);
      const run = await tx.workflowExecution.findFirst({where: {id: executionId, currentStepId: stepId,
        status: active(), coldPausedAt: null}, include: {workflow: {include: {project: true}}}});
      if (!run || (run.coldNextActionAt && run.coldNextActionAt > new Date())) return;
      const now = new Date();
      if (run.workflow.project.disabled || !run.workflow.enabled) {
        await tx.workflowExecution.update({where: {id: executionId}, data: {coldNextActionAt: new Date(now.getTime() + POLL),
          coldDeferReason: run.workflow.project.disabled ? 'PROJECT_DISABLED' : 'WORKFLOW_DISABLED'}});
        return;
      }
      const due = new Date(now.getTime() + delayMs);
      await tx.workflowStepExecution.create({data: {executionId, stepId, status: 'COMPLETED',
        startedAt: now, completedAt: now, output: {resumeAt: due.toISOString()}}});
      await tx.workflowExecution.update({where: {id: executionId}, data: {currentStepId: nextStepId,
        status: 'WAITING', coldNextActionAt: due, coldDeferReason: 'CADENCE_DELAY'}});
    });
  }

  static async setPaused(projectId: string, workflowId: string, executionId: string, paused: boolean, actorUserId: string | null) {
    return prisma.$transaction(async tx => {
      await this.lockRun(tx, executionId);
      const run = await tx.workflowExecution.findFirst({where: {id: executionId, workflowId, workflow: {projectId}, contact: {projectId}},
        include: {currentStep: {select: {config: true, type: true}}}});
      if (!run) throw new HttpException(404, 'Workflow execution not found');
      const atColdTouch = run.currentStep?.type === 'SEND_EMAIL' && isColdWorkflowConfig(run.currentStep.config);
      if (!ACTIVE.in.some(status => status === run.status) || (!atColdTouch && run.coldDeferReason !== 'CADENCE_DELAY')) {
        throw new HttpException(409, 'WORKFLOW_RUN_NOT_AT_ACTIVE_COLD_TOUCH');
      }
      if (!!run.coldPausedAt === paused) return run;
      const now = new Date();
      const updated = await tx.workflowExecution.update({where: {id: executionId}, data: {
        coldPausedAt: paused ? now : null,
        coldNextActionAt: run.coldDeferReason === 'CADENCE_DELAY' || paused ? run.coldNextActionAt ?? now : now,
      }});
      await tx.event.create({data: {projectId, name: paused ? 'workflow.cold.paused' : 'workflow.cold.resumed',
        data: {executionId, workflowId, actorUserId}}});
      return updated;
    });
  }
}
