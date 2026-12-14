import type {
  Contact,
  Prisma,
  Template,
  Workflow,
  WorkflowAgentOutcome,
  WorkflowExecution,
  WorkflowStep,
  WorkflowStepExecution,
} from '@plunk/db';
import {StepExecutionStatus, WorkflowExecutionStatus} from '@plunk/db';
import {toPrismaJson} from '@plunk/types';
import {renderTemplate, WorkflowStepConfigSchemas, type ColdWorkflowSend} from '@plunk/shared';
import {randomUUID} from 'node:crypto';
import dns from 'node:dns/promises';
import net from 'node:net';
import signale from 'signale';
import {Agent, fetch} from 'undici';
import type {RequestInit, Response} from 'undici';

import {prisma} from '../database/prisma.js';
import {HttpException, NotAllowed} from '../exceptions/index.js';
import {AGENTS_ENABLED, DASHBOARD_URI} from '../app/constants.js';
import {AgentService, type AgentCallback, type AgentContent, type AgentEndpoint, type WorkflowAgentInvocation} from './AgentService.js';

import {ContactFieldService} from './ContactFieldService.js';
import {EmailService} from './EmailService.js';
import {NtfyService} from './NtfyService.js';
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

export function coldSenderAccountIds(config: ColdWorkflowSend) {
  return config.sender.mode === 'FIXED' ? [config.sender.emailAccountId] : config.sender.emailAccountIds;
}

// A step's error is rethrown through the catch of every step before it in the same run, which
// had completed; the step it came from has handled it, so those pass it up untouched.
const handledFailures = new WeakSet<object>();

class BlockedAddressError extends Error {
  constructor(address: string) {
    super(`Webhook URL resolves to a private/internal IP address: ${address}`);
  }
}

type StepConfig = Prisma.JsonValue;
type StepResult = Record<string, unknown>;
type WorkflowExecutionWithRelations = WorkflowExecution & {contact: Contact; workflow: Workflow};
type WorkflowStepWithTemplate = WorkflowStep & {template?: Template | null};
type WorkflowStepWithTransitions = WorkflowStep & {
  outgoingTransitions?: Array<{
    id: string;
    condition: Prisma.JsonValue;
    priority: number;
    toStep: WorkflowStep;
  }>;
};

export class WorkflowExecutionService {
  static async lockRun(tx: Prisma.TransactionClient, id: string) {
    await tx.$queryRaw`SELECT id FROM workflow_executions WHERE id = ${id} FOR UPDATE`;
  }

  /** The caller holds the run lock (including run UPDATEs by bulk cancel and reply-stop). */
  static async stopAgentWaits(tx: Prisma.TransactionClient, executionIds: string[], reason: string, now = new Date()) {
    await tx.workflowStepExecution.updateMany({where: {executionId: {in: executionIds}, status: 'WAITING',
      agentDefinitionId: {not: null}, callbackTerminalAt: null}, data: {agentOutcome: 'CANCELLED',
      callbackTerminalAt: now, agentNextAttemptAt: null, status: 'SKIPPED', completedAt: now, error: reason}});
  }

  /** Called in the same transaction as receipt processing, never from an unscoped reply. */
  public static async stopOnAccountReply(tx: Prisma.TransactionClient, input: {
    projectId: string; accountId: string; contactId: string; executionId: string;
  }) {
    const {projectId, accountId, contactId, executionId} = input;
    const {count} = await tx.workflowExecution.updateMany({
      where: {id: executionId, contactId, contact: {projectId}, workflow: {projectId}, emailAccountId: accountId,
        status: {in: ['RUNNING', 'WAITING']}},
      data: {status: 'CANCELLED', exitReason: 'HUMAN_REPLY', completedAt: new Date(), coldNextActionAt: null},
    });
    if (!count) return false;
    await this.stopAgentWaits(tx, [executionId], 'HUMAN_REPLY');
    await tx.email.updateMany({
      where: {projectId, contactId, workflowExecutionId: executionId, emailAccountId: accountId,
        sourceType: 'WORKFLOW', status: {in: ['PENDING', 'SCHEDULED']}},
      data: {status: 'CANCELLED', error: 'HUMAN_REPLY'},
    });
    return true;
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

  /**
   * Process a single step execution
   * This is the main entry point for executing workflow steps
   */
  public static async processStepExecution(executionId: string, stepId: string): Promise<void> {
    signale.info(`[WORKFLOW] Processing step execution: ${executionId} -> ${stepId}`);

    const initialExecution = await prisma.workflowExecution.findUnique({
      where: {id: executionId},
      include: {
        workflow: {
          include: {
            steps: {
              include: {
                template: true,
                outgoingTransitions: {
                  orderBy: {priority: 'asc'},
                  include: {toStep: true},
                },
              },
            },
            project: {
              select: {disabled: true, id: true, name: true},
            },
          },
        },
        contact: true,
      },
    });

    if (!initialExecution) {
      signale.error(`[WORKFLOW] Execution ${executionId} not found`);
      throw new HttpException(404, 'Workflow execution not found');
    }

    signale.info(`[WORKFLOW] Execution ${executionId} status: ${initialExecution.status}`);

    // For WAITING executions, check if this is a delayed step that's ready to execute
    if (initialExecution.status === WorkflowExecutionStatus.WAITING) {
      signale.info(`[WORKFLOW] Execution ${executionId} is WAITING, resuming from delay`);
    } else if (initialExecution.status !== WorkflowExecutionStatus.RUNNING) {
      signale.info(
        `[WORKFLOW] Execution ${executionId} already completed or cancelled with status ${initialExecution.status}, skipping`,
      );
      return;
    }

    if (initialExecution.coldPausedAt) return;
    const current = initialExecution.workflow.steps.find(s => s.id === stepId);
    const managedTouch = current?.type === 'SEND_EMAIL' && initialExecution.currentStepId === stepId &&
      initialExecution.coldSenderBound && initialExecution.coldNextActionAt && await prisma.workflowStepExecution.findFirst({
        where: {executionId, stepId, status: 'WAITING', OR: [{agentDefinitionId: {not: null}}, {emails: {some: {requiresAccountSmtp: true}}}]},
        select: {id: true},
      });
    if (current?.type === 'SEND_EMAIL' && (isColdWorkflowConfig(current.config) || managedTouch)) {
      const next = await this.tickColdSend(executionId, stepId, result =>
        this.selectNextStep(initialExecution, current, result)?.id ?? null);
      if (next) await this.processStepExecution(executionId, next);
      return;
    }
    if (initialExecution.coldNextActionAt && (initialExecution.currentStepId !== stepId || initialExecution.coldNextActionAt > new Date())) return;
    if (current?.type === 'DELAY' && initialExecution.workflow.steps.some(s => s.type === 'SEND_EMAIL' && isColdWorkflowConfig(s.config))) {
      const {amount, unit} = WorkflowStepConfigSchemas.delay.parse(current.config);
      const delayMs = amount * {minutes: 60_000, hours: 3_600_000, days: 86_400_000}[unit];
      const next = current.outgoingTransitions[0]?.toStep;
      // A terminal delay has no subsequent cold touch; retain its existing behavior.
      if (next) {
        await this.scheduleColdDelay(executionId, stepId, next.id, delayMs);
        return;
      }
    }

    if (initialExecution.workflow.project.disabled) {
      signale.warn(
        `[WORKFLOW] Project ${initialExecution.workflow.projectId} (${initialExecution.workflow.project.name}) is disabled, cancelling workflow execution ${executionId}`,
      );
      await this.updateUnlessCancelled(executionId, {
        status: WorkflowExecutionStatus.CANCELLED,
        completedAt: new Date(),
        exitReason: 'Project disabled',
      });
      return;
    }

    // Note: We allow running executions to complete even if workflow is disabled
    // This prevents disruption to contacts who are already in the workflow
    // Only NEW executions are prevented when workflow is disabled (see startExecution in WorkflowService)
    if (!initialExecution.workflow.enabled) {
      signale.info(
        `[WORKFLOW] Workflow ${initialExecution.workflow.id} (${initialExecution.workflow.name}) is disabled, but allowing execution ${executionId} to continue`,
      );
      // Allow execution to continue - no action needed
    }

    const step = initialExecution.workflow.steps.find(s => s.id === stepId);
    if (!step) {
      signale.error(`[WORKFLOW] Step ${stepId} not found in workflow ${initialExecution.workflow.id}`);
      throw new HttpException(404, 'Step not found in workflow');
    }

    signale.info(`[WORKFLOW] Found step: ${step.name} (${step.type})`);

    // Track if this execution was in WAITING state (meaning it's a delayed step)
    const isResumingFromDelay = initialExecution.status === WorkflowExecutionStatus.WAITING;

    // If workflow execution is WAITING (e.g., from a delay), set it back to RUNNING
    let execution = initialExecution;
    if (initialExecution.status === WorkflowExecutionStatus.WAITING) {
      signale.info(`[WORKFLOW] Setting execution ${executionId} from WAITING to RUNNING`);
      if (
        !(await this.updateUnlessCancelled(executionId, {
          status: WorkflowExecutionStatus.RUNNING,
          currentStepId: stepId,
        }))
      ) {
        return;
      }

      // Re-fetch the execution with the updated status
      const updatedExecution = await prisma.workflowExecution.findUnique({
        where: {id: executionId},
        include: {
          workflow: {
            include: {
              steps: {
                include: {
                  template: true,
                  outgoingTransitions: {
                    orderBy: {priority: 'asc'},
                    include: {toStep: true},
                  },
                },
              },
              project: {
                select: {disabled: true, id: true, name: true},
              },
            },
          },
          contact: true,
        },
      });

      if (!updatedExecution) {
        signale.error(`[WORKFLOW] Execution ${executionId} not found after status update`);
        throw new HttpException(404, 'Workflow execution not found');
      }

      execution = updatedExecution;

      signale.info(`[WORKFLOW] Execution ${executionId} status updated to RUNNING`);
    }

    // Create or get step execution record
    let stepExecution = await prisma.workflowStepExecution.findFirst({
      where: {
        executionId,
        stepId,
        status: {in: [StepExecutionStatus.PENDING, StepExecutionStatus.RUNNING]},
      },
    });

    if (!stepExecution) {
      signale.info(`[WORKFLOW] Creating new step execution for ${executionId} -> ${stepId}`);
      try {
        stepExecution = await prisma.workflowStepExecution.create({
          data: {
            executionId,
            stepId,
            status: StepExecutionStatus.RUNNING,
            startedAt: new Date(),
          },
        });
        signale.info(`[WORKFLOW] Created step execution ${stepExecution.id}`);
      } catch (error) {
        signale.error(`[WORKFLOW] Failed to create step execution for ${executionId} -> ${stepId}:`, error);
        throw error;
      }
    } else {
      stepExecution = await prisma.workflowStepExecution.update({
        where: {id: stepExecution.id},
        data: {
          status: StepExecutionStatus.RUNNING,
          startedAt: stepExecution.startedAt || new Date(),
        },
      });
      signale.info(`[WORKFLOW] Updated existing step execution ${stepExecution.id} to RUNNING`);
    }

    // True once the step itself has completed: an error after that comes from moving on from it
    let stepCompleted = false;

    try {
      signale.info(`[WORKFLOW] Executing step ${stepId} of type ${step.type}`);
      const result = await this.executeStep(step, execution, stepExecution);
      signale.info(`[WORKFLOW] Step ${stepId} executed successfully`);

      // Check if step is in a waiting state (WAIT_FOR_EVENT steps only)
      // DELAY steps mark themselves as COMPLETED and queue the next step
      const updatedStepExecution = await prisma.workflowStepExecution.findUnique({
        where: {id: stepExecution.id},
      });

      if (updatedStepExecution?.status === StepExecutionStatus.WAITING) {
        // Don't mark as completed or process next steps - the step will be resumed later
        return;
      }

      // Check if the workflow execution is now in WAITING state (DELAY steps do this)
      // Only check this if we're NOT resuming from a delay - if we are resuming,
      // we've already set it to RUNNING and the step just executed
      if (!isResumingFromDelay) {
        const updatedExecution = await prisma.workflowExecution.findUnique({
          where: {id: execution.id},
        });

        if (updatedExecution?.status === WorkflowExecutionStatus.WAITING) {
          // Workflow is waiting (DELAY step has queued the next step) - don't process next steps now
          return;
        }
      }

      // Mark step as completed (for normal steps that complete immediately)
      await prisma.workflowStepExecution.update({
        where: {id: stepExecution.id},
        data: {
          status: StepExecutionStatus.COMPLETED,
          completedAt: new Date(),
          output: result ? toPrismaJson(result) : undefined,
        },
      });
      stepCompleted = true;

      // Determine next step(s) based on transitions and conditions
      await this.processNextSteps(execution, step, result);
    } catch (error) {
      const message = error instanceof Error ? error.message : 'Unknown error';
      // Pass up untouched an error a later step of this run already handled. An error of this step
      // itself is always handled, even one another execution it resumed through an event already
      // handled: this step failed too.
      const isObject = typeof error === 'object' && error !== null;
      if (stepCompleted && isObject && handledFailures.has(error)) {
        throw error;
      }
      if (isObject) {
        handledFailures.add(error);
      }

      signale.error(`[WORKFLOW] Error executing step ${step.id}:`, error);
      // Mark step as failed, unless it completed: then moving on from it is what failed, and the
      // step keeps its result with the error
      await prisma.workflowStepExecution.update({
        where: {id: stepExecution.id},
        data: stepCompleted
          ? {error: message}
          : {status: StepExecutionStatus.FAILED, completedAt: new Date(), error: message},
      });

      if (await this.updateUnlessCancelled(executionId, {
        status: WorkflowExecutionStatus.FAILED,
        completedAt: new Date(),
      })) {
        await NtfyService.notifyWorkflowExecutionFailed(
          initialExecution.workflow.name,
          initialExecution.workflow.project.name,
          initialExecution.workflow.project.id,
          initialExecution.contact.email,
          message,
        );
      }

      throw error;
    }
  }

  /**
   * Process timeout for a WAIT_FOR_EVENT step
   * Called by BullMQ worker when timeout job executes
   */
  public static async processTimeout(executionId: string, stepId: string, stepExecutionId: string): Promise<void> {
    const stepExecution = await prisma.workflowStepExecution.findUnique({
      where: {id: stepExecutionId},
      include: {
        execution: true,
        step: {
          include: {
            outgoingTransitions: {
              include: {toStep: true},
              orderBy: {priority: 'asc'},
            },
          },
        },
      },
    });

    if (!stepExecution) {
      return;
    }

    // Only process if step is still waiting (event might have arrived before timeout)
    // and the execution was not cancelled
    if (
      stepExecution.status !== StepExecutionStatus.WAITING ||
      stepExecution.execution.status === WorkflowExecutionStatus.CANCELLED
    ) {
      return;
    }

    // Mark step as completed with timeout, unless the event claimed the wait since it was read
    const {count} = await prisma.workflowStepExecution.updateMany({
      where: {id: stepExecution.id, status: StepExecutionStatus.WAITING},
      data: {
        status: StepExecutionStatus.COMPLETED,
        completedAt: new Date(),
        output: {
          timedOut: true,
          eventName:
            stepExecution.step.config &&
            typeof stepExecution.step.config === 'object' &&
            'eventName' in stepExecution.step.config
              ? stepExecution.step.config.eventName
              : undefined,
        },
      },
    });

    if (count === 0) {
      return;
    }

    // Continue workflow - find transitions with timeout/fallback logic
    const transitions = stepExecution.step.outgoingTransitions || [];
    const fallbackTransition = transitions.find(
      t =>
        (t.condition &&
          typeof t.condition === 'object' &&
          'branch' in t.condition &&
          t.condition.branch === 'timeout') ||
        (t.condition && typeof t.condition === 'object' && 'fallback' in t.condition && t.condition.fallback === true),
    );

    if (fallbackTransition) {
      // Follow timeout branch
      if (
        await this.updateUnlessCancelled(stepExecution.executionId, {
          status: WorkflowExecutionStatus.RUNNING,
          currentStepId: fallbackTransition.toStep.id,
        })
      ) {
        await this.processStepExecution(stepExecution.executionId, fallbackTransition.toStep.id);
      }
    } else if (transitions.length > 0) {
      // No timeout branch, follow first transition
      const firstTransition = transitions[0];
      if (firstTransition?.toStep) {
        const nextStep = firstTransition.toStep;
        if (
          await this.updateUnlessCancelled(stepExecution.executionId, {
            status: WorkflowExecutionStatus.RUNNING,
            currentStepId: nextStep.id,
          })
        ) {
          await this.processStepExecution(stepExecution.executionId, nextStep.id);
        }
      }
    } else {
      // No transitions, complete workflow
      await this.updateUnlessCancelled(stepExecution.executionId, {
        status: WorkflowExecutionStatus.COMPLETED,
        completedAt: new Date(),
      });
    }
  }

  /**
   * End a DELAY step that had no step after it when the delay started
   * Called by BullMQ worker when the delay-end job executes
   */
  public static async processDelayEnd(executionId: string, stepId: string): Promise<void> {
    const execution = await prisma.workflowExecution.findUnique({where: {id: executionId}});

    // Cancelled, deleted, or already moved on: nothing left to end
    if (execution?.status !== WorkflowExecutionStatus.WAITING) {
      return;
    }

    // A step may have been connected after the delay while the contact was waiting
    const firstTransition = await prisma.workflowTransition.findFirst({
      where: {fromStepId: stepId},
      orderBy: {priority: 'asc'},
    });

    if (firstTransition) {
      if (
        await this.updateUnlessCancelled(executionId, {
          status: WorkflowExecutionStatus.RUNNING,
          currentStepId: firstTransition.toStepId,
        })
      ) {
        await this.processStepExecution(executionId, firstTransition.toStepId);
      }
      return;
    }

    // The delay was the last step, so the workflow is done (guarded on WAITING so a cancel that lands first wins)
    await prisma.workflowExecution.updateMany({
      where: {id: executionId, status: WorkflowExecutionStatus.WAITING},
      data: {
        status: WorkflowExecutionStatus.COMPLETED,
        completedAt: new Date(),
        currentStepId: null,
      },
    });
  }

  /**
   * Handle event occurrence and resume waiting workflows
   */
  public static async handleEvent(
    projectId: string,
    eventName: string,
    contactId?: string,
    data?: Record<string, unknown>,
  ): Promise<void> {
    // Find workflows waiting for this event (a cancelled execution keeps its wait step WAITING)
    const waitingExecutions = await prisma.workflowStepExecution.findMany({
      where: {
        status: StepExecutionStatus.WAITING,
        execution: {
          workflow: {projectId},
          status: {not: WorkflowExecutionStatus.CANCELLED},
          ...(contactId ? {contactId} : {}),
        },
        step: {
          type: 'WAIT_FOR_EVENT',
        },
      },
      include: {
        execution: {
          include: {
            contact: true,
            workflow: true,
          },
        },
        step: {
          include: {
            outgoingTransitions: {
              orderBy: {priority: 'asc'},
              include: {toStep: true},
            },
          },
        },
      },
    });

    for (const stepExecution of waitingExecutions) {
      const config = stepExecution.step.config;

      if (config && typeof config === 'object' && 'eventName' in config && config.eventName === eventName) {
        // Event matches. Claim the wait before resuming it: the list above can be stale by now,
        // as the same event may be delivered twice at once (SES notifications, repeated clicks)
        // or tracked again while an earlier wait of this loop was resumed. Whoever moves the
        // step out of WAITING resumes it; everyone else leaves it alone.
        const {count} = await prisma.workflowStepExecution.updateMany({
          where: {id: stepExecution.id, status: StepExecutionStatus.WAITING},
          data: {
            status: StepExecutionStatus.COMPLETED,
            completedAt: new Date(),
            output: toPrismaJson({
              eventName,
              eventData: data ? toPrismaJson(data) : undefined,
              receivedAt: new Date().toISOString(),
            }),
          },
        });

        if (count === 0) {
          continue;
        }

        // Cancel any pending timeout job. Best effort: a timeout job that is already running
        // cannot be removed, and it will find the wait claimed and stop. Failing here would
        // leave the claimed execution with nobody to move it on.
        try {
          await QueueService.cancelWorkflowTimeout(stepExecution.id);
        } catch (error) {
          signale.warn(`[WORKFLOW] Could not cancel the timeout of step execution ${stepExecution.id}:`, error);
        }

        await this.processNextSteps(stepExecution.execution, stepExecution.step, {eventReceived: true});
      }
    }
  }

  private static async executeStep(
    step: WorkflowStepWithTemplate,
    execution: WorkflowExecutionWithRelations,
    stepExecution: WorkflowStepExecution,
  ): Promise<StepResult> {
    const config = step.config;

    switch (step.type) {
      case 'TRIGGER':
        return await this.executeTrigger(step, execution, stepExecution, config);

      case 'SEND_EMAIL':
        return await this.executeSendEmail(step, execution, stepExecution, config);

      case 'DELAY':
        return await this.executeDelay(step, execution, stepExecution, config);

      case 'WAIT_FOR_EVENT':
        return await this.executeWaitForEvent(step, execution, stepExecution, config);

      case 'CONDITION':
        return await this.executeCondition(step, execution, stepExecution, config);

      case 'EXIT':
        return await this.executeExit(step, execution, stepExecution, config);

      case 'WEBHOOK':
        return await this.executeWebhook(step, execution, stepExecution, config);

      case 'UPDATE_CONTACT':
        return await this.executeUpdateContact(step, execution, stepExecution, config);

      default:
        throw new Error(`Unknown step type: ${step.type}`);
    }
  }

  /**
   * TRIGGER step - Entry point of workflow
   */
  private static async executeTrigger(
    _step: WorkflowStep,
    _execution: WorkflowExecutionWithRelations,
    _stepExecution: WorkflowStepExecution,
    config: StepConfig,
  ): Promise<StepResult> {
    const eventName = config && typeof config === 'object' && 'eventName' in config ? config.eventName : 'manual';
    return {
      triggered: true,
      eventName,
      timestamp: new Date().toISOString(),
    };
  }

  private static async selectAccount(tx: Prisma.TransactionClient, projectId: string, run: {
    coldSenderBound: boolean; emailAccountId: string | null; contact: {userId: string | null};
  }, config: ColdWorkflowSend) {
    const ids = coldSenderAccountIds(config);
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

  /** One persisted touch per cold node visit. The run lock serializes duplicate jobs, controls and reply-stop. */
  private static async tickColdSend(executionId: string, stepId: string, next: (result: {emailId: string; sentAt: Date}) => string | null) {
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
        const {WorkflowService} = await import('./WorkflowService.js');
        validated = await WorkflowService.validateColdReferences(tx, projectId, step.type, step.config, step.templateId, step.agentId);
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

  /**
   * SEND_EMAIL step - Send an email to the contact or a custom recipient
   */
  private static async executeSendEmail(
    step: WorkflowStepWithTemplate,
    execution: WorkflowExecutionWithRelations,
    stepExecution: WorkflowStepExecution,
    config: StepConfig,
  ): Promise<StepResult> {
    if (!step.template) {
      throw new Error('No template configured for SEND_EMAIL step');
    }

    const stepConfig = WorkflowStepConfigSchemas.sendEmail.parse(config);
    const recipientConfig = stepConfig.recipient || {type: 'CONTACT' as const};

    // Get contact data for variable substitution
    const contact = execution.contact;
    const contactData =
      contact.data && typeof contact.data === 'object' && !Array.isArray(contact.data)
        ? (contact.data as Record<string, unknown>)
        : {};

    const executionContext =
      execution.context && typeof execution.context === 'object' && !Array.isArray(execution.context)
        ? (execution.context as Record<string, unknown>)
        : {};

    const variables = {
      id: contact.id,
      email: contact.email,
      ...contactData,
      ...executionContext,
      data: contactData,
      event: executionContext,
      unsubscribeUrl: `${DASHBOARD_URI}/unsubscribe/${contact.id}`,
      subscribeUrl: `${DASHBOARD_URI}/subscribe/${contact.id}`,
      manageUrl: `${DASHBOARD_URI}/manage/${contact.id}`,
    };

    const renderedSubject = this.renderTemplate(step.template.subject, variables);
    const renderedBody = this.renderTemplate(step.template.body, variables);

    // Schema validation ensures customEmail exists when type is CUSTOM
    const recipientEmail = recipientConfig.type === 'CUSTOM' ? recipientConfig.customEmail! : contact.email;

    const email = await EmailService.sendWorkflowEmail({
      projectId: execution.workflow.projectId,
      contactId: contact.id, // Keep original contact for tracking
      workflowExecutionId: execution.id,
      workflowStepExecutionId: stepExecution.id, // Use stepExecution.id, not step.id
      templateId: step.template.id,
      subject: renderedSubject,
      body: renderedBody,
      from: step.template.from,
      fromName: step.template.fromName || undefined,
      replyTo: step.template.replyTo || undefined,
      recipientEmail: recipientConfig.type === 'CUSTOM' ? recipientConfig.customEmail : undefined,
    });

    return {
      emailId: email.id,
      sentAt: email.createdAt,
      recipientType: recipientConfig.type,
      recipientEmail,
    };
  }

  private static async scheduleColdDelay(executionId: string, stepId: string, nextStepId: string, delayMs: number) {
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

  /**
   * DELAY step - Wait for a specified duration
   */
  private static async executeDelay(
    _step: WorkflowStep,
    _execution: WorkflowExecutionWithRelations,
    stepExecution: WorkflowStepExecution,
    config: StepConfig,
  ): Promise<StepResult> {
    const {amount, unit} = WorkflowStepConfigSchemas.delay.parse(config);

    let delayMs = 0;

    switch (unit) {
      case 'minutes':
        delayMs = amount * 60 * 1000;
        break;
      case 'hours':
        delayMs = amount * 60 * 60 * 1000;
        break;
      case 'days':
        delayMs = amount * 24 * 60 * 60 * 1000;
        break;
      default:
        throw new Error(`Unknown delay unit: ${unit}`);
    }

    const resumeAt = new Date(Date.now() + delayMs);

    // Mark step as completed immediately (BullMQ handles the delay)
    await prisma.workflowStepExecution.update({
      where: {id: stepExecution.id},
      data: {
        status: StepExecutionStatus.COMPLETED,
        completedAt: new Date(),
        output: {
          delayAmount: amount,
          delayUnit: unit,
          resumeAt: resumeAt.toISOString(),
        },
      },
    });

    // Update workflow execution to waiting (a cancelled one stays cancelled; what is queued below then does nothing)
    await this.updateUnlessCancelled(_execution.id, {status: WorkflowExecutionStatus.WAITING});

    // Find next steps to queue
    const transitions = await prisma.workflowTransition.findMany({
      where: {fromStepId: _step.id},
      include: {toStep: true},
      orderBy: {priority: 'asc'},
    });

    if (transitions.length > 0) {
      const firstTransition = transitions[0];
      if (firstTransition?.toStep) {
        const nextStep = firstTransition.toStep;
        await QueueService.queueWorkflowStep(_execution.id, nextStep.id, Math.max(0, delayMs));
      }
    } else {
      // Nothing follows the delay: still schedule its end, or the execution would never leave WAITING
      await QueueService.queueWorkflowDelayEnd(_execution.id, _step.id, stepExecution.id, Math.max(0, delayMs));
    }

    return {
      delayAmount: amount,
      delayUnit: unit,
      resumeAt: resumeAt.toISOString(),
      queued: true,
    };
  }

  /**
   * WAIT_FOR_EVENT step - Wait for a specific event to occur
   */
  private static async executeWaitForEvent(
    _step: WorkflowStep,
    _execution: WorkflowExecutionWithRelations,
    stepExecution: WorkflowStepExecution,
    config: StepConfig,
  ): Promise<StepResult> {
    const {eventName, timeout} = WorkflowStepConfigSchemas.waitForEvent.parse(config);

    const timeoutDate = timeout ? new Date(Date.now() + timeout * 1000) : null;

    await prisma.workflowStepExecution.update({
      where: {id: stepExecution.id},
      data: {
        status: StepExecutionStatus.WAITING,
        executeAfter: timeoutDate,
      },
    });

    // Once the legacy event wait is registered, its event and timeout handlers own the wake-up.
    await this.updateUnlessCancelled(_execution.id, {status: WorkflowExecutionStatus.WAITING,
      ...(_execution.coldNextActionAt ? {coldNextActionAt: null, coldDeferReason: null} : {})});

    if (timeout && timeout > 0) {
      const timeoutMs = timeout * 1000;
      await QueueService.queueWorkflowTimeout(_execution.id, _step.id, stepExecution.id, timeoutMs);
    }

    return {
      eventName,
      timeout: timeout || null,
      waitingUntil: timeoutDate?.toISOString() || 'indefinite',
    };
  }

  /**
   * CONDITION step - Evaluate a condition and determine branching
   */
  private static async executeCondition(
    _step: WorkflowStep,
    execution: WorkflowExecutionWithRelations,
    _stepExecution: WorkflowStepExecution,
    config: StepConfig,
  ): Promise<StepResult> {
    const parsed = WorkflowStepConfigSchemas.condition.parse(config);

    const contact = execution.contact;
    const contactData =
      contact.data && typeof contact.data === 'object' && !Array.isArray(contact.data)
        ? (contact.data as Record<string, unknown>)
        : {};
    const context = execution.context || {};

    // Resolve the field value (support dot notation)
    // Structure allows access to:
    // - contact.email, contact.subscribed
    // - data.firstName, data.lastName, etc.
    // - workflow.* (execution context - alias for event data)
    // - event.* (event data that triggered the workflow)
    const fieldData = {
      contact: {
        email: contact.email,
        subscribed: contact.subscribed,
      },
      data: contactData,
      workflow: context,
      event: context, // Alias for easier access to event data
    };

    // Multi-branch mode (switch/case)
    if ('mode' in parsed && parsed.mode === 'multi') {
      const actualValue = this.resolveField(parsed.field, fieldData);

      for (const branch of parsed.branches) {
        if (this.evaluateCondition(actualValue, branch.operator, branch.value)) {
          return {
            field: parsed.field,
            mode: 'multi',
            matchedBranch: branch.name,
            actualValue,
            branch: branch.id,
          };
        }
      }

      // No branch matched — use default
      return {
        field: parsed.field,
        mode: 'multi',
        matchedBranch: 'default',
        actualValue,
        branch: 'default',
      };
    }

    // Legacy binary mode (if/else)
    const field = parsed.field;
    const operator = 'operator' in parsed ? parsed.operator : 'equals';
    const value = 'value' in parsed ? parsed.value : undefined;
    const actualValue = this.resolveField(field, fieldData);
    const result = this.evaluateCondition(actualValue, operator, value);

    return {
      field,
      operator,
      expectedValue: value,
      // Convert undefined to null so it's preserved in JSON (JSON.stringify removes undefined)
      actualValue: actualValue === undefined ? null : actualValue,
      result,
      branch: result ? 'yes' : 'no',
    };
  }

  /**
   * EXIT step - Terminate the workflow
   */
  private static async executeExit(
    _step: WorkflowStep,
    execution: WorkflowExecutionWithRelations,
    _stepExecution: WorkflowStepExecution,
    config: StepConfig,
  ): Promise<StepResult> {
    const reason =
      config &&
      typeof config === 'object' &&
      !Array.isArray(config) &&
      'reason' in config &&
      typeof config.reason === 'string'
        ? config.reason
        : 'exit_step';

    // Mark workflow as exited (a cancelled one stays cancelled, so nothing after this step runs)
    await this.updateUnlessCancelled(execution.id, {
      status: WorkflowExecutionStatus.EXITED,
      exitReason: reason || undefined,
      completedAt: new Date(),
    });

    return {
      exited: true,
      reason,
    };
  }

  /**
   * True if a dotted-quad IPv4 address is in a private/reserved range.
   */
  private static isPrivateIpv4(addr: string): boolean {
    const parts = addr.split('.').map(Number);
    const a = parts[0] ?? -1;
    const b = parts[1] ?? -1;

    return (
      a === 127 || // 127.0.0.0/8 loopback
      a === 10 || // 10.0.0.0/8 private
      (a === 172 && b >= 16 && b <= 31) || // 172.16.0.0/12 private
      (a === 192 && b === 168) || // 192.168.0.0/16 private
      (a === 169 && b === 254) || // 169.254.0.0/16 link-local / cloud metadata
      (a === 100 && b >= 64 && b <= 127) || // 100.64.0.0/10 shared address space
      a === 0 || // 0.0.0.0/8
      a >= 224 // 224.0.0.0+ multicast and reserved
    );
  }

  /**
   * Expands an IPv6 address into its 8 hextets (16-bit numbers).
   *
   * Handles `::` compression, an optional zone id, and a trailing dotted-quad
   * (e.g. `::ffff:169.254.169.254`). Returns null if the address is malformed —
   * callers must treat that as untrusted.
   */
  private static expandIpv6(addr: string): number[] | null {
    // Drop the zone id (fe80::1%eth0) — it is not part of the address
    const bare = addr.split('%')[0]?.toLowerCase() ?? '';

    // A trailing dotted-quad occupies the final two hextets
    let head = bare;
    const dotted = bare.lastIndexOf(':');
    const tail = bare.slice(dotted + 1);
    let embedded: number[] = [];
    if (tail.includes('.')) {
      if (!net.isIPv4(tail)) {
        return null;
      }
      const [a = 0, b = 0, c = 0, d = 0] = tail.split('.').map(Number);
      embedded = [(a << 8) | b, (c << 8) | d];
      head = bare.slice(0, dotted + 1);
      // `::1.2.3.4` leaves a trailing `::`, `1::1.2.3.4` a trailing `:`
      head = head.endsWith('::') ? head : head.slice(0, -1);
    }

    const halves = head.split('::');
    if (halves.length > 2) {
      return null;
    }

    const toHextets = (part: string) =>
      part === '' ? [] : part.split(':').map(h => (/^[0-9a-f]{1,4}$/.test(h) ? Number.parseInt(h, 16) : Number.NaN));

    const left = toHextets(halves[0] ?? '');
    const right = halves.length === 2 ? toHextets(halves[1] ?? '') : [];

    const fixed = [...left, ...right, ...embedded];
    if (fixed.some(Number.isNaN)) {
      return null;
    }

    if (halves.length === 1) {
      return fixed.length === 8 ? fixed : null;
    }

    const gap = 8 - fixed.length;
    if (gap < 1) {
      return null;
    }

    return [...left, ...new Array<number>(gap).fill(0), ...right, ...embedded];
  }

  /**
   * Validates that an IP address is not in a private/reserved range to prevent SSRF.
   * Blocks loopback, private, link-local, and cloud metadata ranges.
   *
   * IPv6 is range-checked on the parsed hextets rather than by string prefix, so
   * alternate spellings of the same address cannot slip through. Transition
   * mechanisms that embed an IPv4 address (IPv4-mapped, IPv4-compatible, 6to4,
   * NAT64, Teredo) are unwrapped and the embedded IPv4 re-validated.
   */
  private static isPrivateIp(ip: string): boolean {
    if (net.isIPv4(ip)) {
      return WorkflowExecutionService.isPrivateIpv4(ip);
    }

    if (net.isIPv6(ip)) {
      const h = WorkflowExecutionService.expandIpv6(ip);
      if (!h) {
        return true;
      }

      const [h0 = 0, h1 = 0, h2 = 0, h3 = 0, h4 = 0, h5 = 0, h6 = 0, h7 = 0] = h;
      const v4 = (hi: number, lo: number) => `${hi >> 8}.${hi & 0xff}.${lo >> 8}.${lo & 0xff}`;
      const topZero = h0 === 0 && h1 === 0 && h2 === 0 && h3 === 0 && h4 === 0;

      // ::/128 unspecified and ::1/128 loopback
      if (topZero && h5 === 0 && h6 === 0 && (h7 === 0 || h7 === 1)) {
        return true;
      }

      // ::ffff:0:0/96 IPv4-mapped and ::/96 IPv4-compatible (deprecated)
      if (topZero && (h5 === 0xffff || h5 === 0)) {
        return WorkflowExecutionService.isPrivateIpv4(v4(h6, h7));
      }

      // 64:ff9b::/96 and 64:ff9b:1::/48 NAT64 (RFC 6052, RFC 8215)
      if (h0 === 0x0064 && h1 === 0xff9b) {
        return h2 === 0x0001 ? true : WorkflowExecutionService.isPrivateIpv4(v4(h6, h7));
      }

      // 2002::/16 6to4 (RFC 3056) — the embedded IPv4 is the tunnel endpoint
      if (h0 === 0x2002) {
        return WorkflowExecutionService.isPrivateIpv4(v4(h1, h2));
      }

      // 2001:0000::/32 Teredo (RFC 4380) — obfuscated endpoints, block outright
      if (h0 === 0x2001 && h1 === 0x0000) {
        return true;
      }

      return (
        (h0 & 0xffc0) === 0xfe80 || // fe80::/10 link-local
        (h0 & 0xfe00) === 0xfc00 || // fc00::/7 unique local
        (h0 & 0xff00) === 0xff00 || // ff00::/8 multicast
        (h0 === 0x0100 && h1 === 0 && h2 === 0 && h3 === 0) || // 100::/64 discard-only
        (h0 === 0x2001 && h1 === 0x0db8) // 2001:db8::/32 documentation
      );
    }

    // Unknown format — reject to be safe
    return true;
  }

  /**
   * Every webhook connection resolves its hostname through this lookup, so the
   * address that passes the private-IP check is the address the socket connects
   * to, which rules out DNS rebinding.
   * All addresses are checked, so a name with one public and one internal
   * record is rejected rather than relying on which one gets tried first.
   * The caller's family and hints are passed through, so a socket that asks for
   * IPv4 is never handed an IPv6 address (or the other way round).
   */
  private static webhookLookup(...[hostname, options, callback]: Parameters<net.LookupFunction>): void {
    dns
      .lookup(hostname, {all: true, family: options.family, hints: options.hints})
      .then(addresses => {
        if (addresses.length === 0) {
          throw new Error(`Webhook URL hostname did not resolve: ${hostname}`);
        }
        const blocked = addresses.find(a => WorkflowExecutionService.isPrivateIp(a.address));
        if (blocked) {
          throw new BlockedAddressError(blocked.address);
        }
        return addresses;
      })
      .then(
        addresses =>
          options.all ? callback(null, addresses) : callback(null, addresses[0]!.address, addresses[0]!.family),
        (err: Error) => callback(err, ''),
      );
  }

  private static readonly webhookAgent = new Agent({
    connect: {
      lookup: (...args) => WorkflowExecutionService.webhookLookup(...args),
    },
  });

  /** SSRF-safe outbound fetch shared by external Agent integrations. */
  public static safeExternalFetch(url: string, options: RequestInit): Promise<Response> {
    // Agent requests contain credential headers and a callback secret: never forward them on redirects.
    return WorkflowExecutionService.safeFetch(url, options, false);
  }

  /**
   * SSRF-safe fetch. Connects only to non-internal addresses (see webhookAgent)
   * and manually follows redirects so each hop goes through the same check.
   */
  private static async safeFetch(url: string, options: RequestInit, followRedirects = true): Promise<Response> {
    const MAX_REDIRECTS = 5;
    let currentUrl = url;

    for (let redirects = 0; redirects <= MAX_REDIRECTS; redirects++) {
      const parsed = new URL(currentUrl);

      if (!followRedirects && (parsed.protocol !== 'https:' || parsed.username || parsed.password)) {
        throw new Error('Agent endpoint must be HTTPS without URL credentials');
      }
      if (parsed.protocol !== 'https:' && parsed.protocol !== 'http:') {
        throw new Error(`Webhook URL scheme not allowed: ${parsed.protocol}`);
      }

      // WHATWG URL keeps the brackets on IPv6 literals (http://[::1]/)
      const hostname =
        parsed.hostname.startsWith('[') && parsed.hostname.endsWith(']')
          ? parsed.hostname.slice(1, -1)
          : parsed.hostname;

      // IP literals never reach the agent's lookup, so they are checked here
      if (net.isIP(hostname) && WorkflowExecutionService.isPrivateIp(hostname)) {
        throw new BlockedAddressError(hostname);
      }

      let response: Response;
      try {
        response = await fetch(currentUrl, {
          ...options,
          dispatcher: WorkflowExecutionService.webhookAgent,
          redirect: 'manual',
          signal: options.signal ? AbortSignal.any([options.signal, AbortSignal.timeout(10_000)]) : AbortSignal.timeout(10_000),
        });
      } catch (error) {
        // fetch wraps connection errors as "fetch failed"; surface the real reason
        if (error instanceof TypeError && error.cause instanceof BlockedAddressError) {
          throw error.cause;
        }
        throw error;
      }

      if (followRedirects && response.status >= 300 && response.status < 400) {
        const location = response.headers.get('location');
        // Release the redirect's body so its socket goes back to the keep-alive pool
        await response.body?.cancel();
        if (!location) {
          throw new Error('Redirect with no Location header');
        }
        // Resolve relative redirects against the current URL
        currentUrl = new URL(location, currentUrl).toString();
        continue;
      }

      return response;
    }

    throw new Error('Too many redirects');
  }

  /**
   * WEBHOOK step - Call an external webhook.
   *
   * Renders `{{vars}}` in `url`, header values, and `body`. The variable
   * scope is a superset of the SEND_EMAIL scope: id, email, contact data,
   * execution context, and subscribe/unsubscribe/manage URLs — plus a
   * webhook-only `event` namespace exposing the trigger event payload.
   * `method` is intentionally NOT rendered — it must remain a literal
   * HTTP verb.
   */
  private static async executeWebhook(
    _step: WorkflowStep,
    execution: WorkflowExecutionWithRelations,
    _stepExecution: WorkflowStepExecution,
    config: StepConfig,
  ): Promise<StepResult> {
    const {url, method, headers, body} = WorkflowStepConfigSchemas.webhook.parse(config);

    const contact = execution.contact;
    const contactData =
      contact.data && typeof contact.data === 'object' && !Array.isArray(contact.data)
        ? (contact.data as Record<string, unknown>)
        : {};
    const executionContext =
      execution.context && typeof execution.context === 'object' && !Array.isArray(execution.context)
        ? (execution.context as Record<string, unknown>)
        : {};
    const context = execution.context || {};

    const variables = {
      id: contact.id,
      email: contact.email,
      ...contactData,
      ...executionContext,
      data: contactData,
      event: context,
      unsubscribeUrl: `${DASHBOARD_URI}/unsubscribe/${contact.id}`,
      subscribeUrl: `${DASHBOARD_URI}/subscribe/${contact.id}`,
      manageUrl: `${DASHBOARD_URI}/manage/${contact.id}`,
    };

    const renderedUrl = this.renderTemplate(url, variables);
    const renderedHeaders = headers
      ? Object.fromEntries(Object.entries(headers).map(([key, value]) => [key, this.renderTemplate(value, variables)]))
      : undefined;
    const renderedBody = body ? this.renderJsonTemplate(body, variables) : undefined;

    const payload = renderedBody || {
      contact: {
        email: contact.email,
        subscribed: contact.subscribed,
        data: contactData,
      },
      workflow: {
        id: execution.workflow.id,
        name: execution.workflow.name,
      },
      execution: {
        id: execution.id,
        startedAt: execution.startedAt,
      },
      event: context, // Include event data that triggered the workflow
    };

    const response = await WorkflowExecutionService.safeFetch(renderedUrl, {
      method,
      headers: {
        'Content-Type': 'application/json',
        ...renderedHeaders,
      },
      body: method !== 'GET' ? JSON.stringify(payload) : undefined,
    });

    const responseData = await response.text();
    let parsedResponse;
    try {
      parsedResponse = JSON.parse(responseData);
    } catch {
      parsedResponse = responseData;
    }

    return {
      url: renderedUrl,
      method,
      statusCode: response.status,
      success: response.ok,
      response: parsedResponse,
    };
  }

  /**
   * Helper: Recursively render template variables in any JSON-shaped value.
   * Strings are rendered, arrays/objects are walked, and non-string scalars
   * (numbers, booleans, null) are returned untouched.
   */
  private static renderJsonTemplate(value: unknown, variables: Record<string, unknown>): unknown {
    if (typeof value === 'string') {
      return this.renderTemplate(value, variables);
    }
    if (Array.isArray(value)) {
      return value.map(item => this.renderJsonTemplate(item, variables));
    }
    if (value !== null && typeof value === 'object') {
      const result: Record<string, unknown> = {};
      for (const [key, child] of Object.entries(value as Record<string, unknown>)) {
        result[key] = this.renderJsonTemplate(child, variables);
      }
      return result;
    }
    return value;
  }

  /**
   * UPDATE_CONTACT step - Update contact data
   */
  private static async executeUpdateContact(
    _step: WorkflowStep,
    execution: WorkflowExecutionWithRelations,
    _stepExecution: WorkflowStepExecution,
    config: StepConfig,
  ): Promise<StepResult> {
    const {updates, subscriptionAction} = WorkflowStepConfigSchemas.updateContact.parse(config);

    const contact = execution.contact;
    const currentData =
      contact.data && typeof contact.data === 'object' && !Array.isArray(contact.data)
        ? (contact.data as Record<string, unknown>)
        : {};

    const hasDataUpdates = updates && Object.keys(updates).length > 0;
    const newData = hasDataUpdates ? {...currentData, ...updates} : currentData;

    const desiredSubscribed =
      subscriptionAction === 'subscribe' ? true : subscriptionAction === 'unsubscribe' ? false : undefined;
    const subscriptionChanging = desiredSubscribed !== undefined && desiredSubscribed !== contact.subscribed;

    const updateData: Prisma.ContactUpdateInput = {};
    if (hasDataUpdates) {
      updateData.data = toPrismaJson(newData);
    }
    if (desiredSubscribed !== undefined) {
      // Written whenever the step asks for a subscription state, not only when the boolean
      // flips: a snoozed contact is already `subscribed = false`, so an `unsubscribe` action
      // on one changes nothing except the snooze -- which must still be cleared, or the sweep
      // would resubscribe someone the workflow just unsubscribed.
      // See SNOOZE_CLEARED_ON_WRITE in ContactService.
      updateData.subscribed = desiredSubscribed;
      updateData.snoozedUntil = null;
    }

    if (Object.keys(updateData).length > 0) {
      await prisma.contact.update({
        where: {id: contact.id},
        data: updateData,
      });
    }

    if (hasDataUpdates) {
      await ContactFieldService.recordKeys(execution.workflow.projectId, Object.keys(newData));
    }

    if (subscriptionChanging) {
      const {EventService} = await import('./EventService.js');
      await EventService.trackEvent(
        execution.workflow.projectId,
        desiredSubscribed ? 'contact.subscribed' : 'contact.unsubscribed',
        contact.id,
      );
    }

    return {
      updated: hasDataUpdates || subscriptionChanging,
      updates,
      newData,
      subscriptionAction,
      subscribed: desiredSubscribed ?? contact.subscribed,
    };
  }

  private static async processNextSteps(
    execution: WorkflowExecutionWithRelations,
    currentStep: WorkflowStepWithTransitions,
    stepResult: StepResult,
  ): Promise<void> {
    const nextStep = this.selectNextStep(execution, currentStep, stepResult);
    const coldTarget = nextStep?.type === 'SEND_EMAIL' && isColdWorkflowConfig(nextStep.config);
    const coldWake = coldTarget || execution.coldNextActionAt
      ? {coldNextActionAt: coldTarget ? new Date() : null, coldDeferReason: null} : {};
    if (!nextStep) {
      await this.updateUnlessCancelled(execution.id, {
        status: WorkflowExecutionStatus.COMPLETED,
        completedAt: new Date(),
        currentStepId: null,
        ...coldWake,
      });
      return;
    }
    if (!(await this.updateUnlessCancelled(execution.id, {
      currentStepId: nextStep.id, status: WorkflowExecutionStatus.RUNNING, ...coldWake,
    }))) return;
    await this.processStepExecution(execution.id, nextStep.id);
  }

  private static selectNextStep(execution: WorkflowExecutionWithRelations, currentStep: WorkflowStepWithTransitions, stepResult: StepResult) {
    for (const transition of currentStep.outgoingTransitions ?? []) {
      const condition = transition.condition;

      // If no condition, always follow
      if (!condition) {
        return transition.toStep;
      }

      // For CONDITION steps, check the branch
      if (
        stepResult.branch &&
        typeof condition === 'object' &&
        condition !== null &&
        !Array.isArray(condition) &&
        'branch' in condition &&
        condition.branch === stepResult.branch
      ) {
        return transition.toStep;
      }

      // For other conditional logic
      if (this.evaluateTransitionCondition(condition, stepResult, execution)) {
        return transition.toStep;
      }
    }
    return null;
  }

  /**
   * Helper: Update an execution unless it has been cancelled
   * Returns false for a cancelled (or deleted) execution, so a cancel that lands while a step runs
   * is never undone by the engine moving on
   */
  private static async updateUnlessCancelled(
    executionId: string,
    data: Prisma.WorkflowExecutionUncheckedUpdateManyInput,
  ): Promise<boolean> {
    const {count} = await prisma.workflowExecution.updateMany({
      where: {id: executionId, status: {not: WorkflowExecutionStatus.CANCELLED}, coldPausedAt: null},
      data,
    });

    if (count === 0) {
      signale.info(`[WORKFLOW] Execution ${executionId} was cancelled or no longer exists, leaving it as it is`);
    }

    return count > 0;
  }

  private static renderTemplate(template: string, variables: Record<string, unknown>): string {
    return renderTemplate(template, variables);
  }

  /**
   * Helper: Resolve field value from object using dot notation
   */
  public static resolveField(field: string, data: Record<string, unknown>): unknown {
    // Accept the legacy "contact.data.X" format by converting to "data.X": "data" is a
    // top-level key, not nested under "contact"
    let normalizedField = field;
    if (field.startsWith('contact.data.')) {
      normalizedField = field.substring(8); // Remove "contact." prefix, leaving "data.X"
    }

    const parts = normalizedField.split('.');
    let value: unknown = data;

    for (const part of parts) {
      if (value && typeof value === 'object' && part in value) {
        value = (value as Record<string, unknown>)[part];
      } else {
        return undefined;
      }
    }

    return value;
  }

  private static evaluateCondition(actualValue: unknown, operator: string, expectedValue: unknown): boolean {
    switch (operator) {
      case 'equals':
        // equals can match null/undefined if expectedValue is also null/undefined
        return actualValue === expectedValue;
      case 'notEquals':
        // Match SegmentService behavior: only match when field exists and is not equal
        // Missing fields (undefined/null) do NOT match
        if (actualValue === undefined || actualValue === null) {
          return false;
        }
        return actualValue !== expectedValue;
      case 'contains':
        // Return false if the value doesn't exist (undefined/null)
        if (actualValue === undefined || actualValue === null) {
          return false;
        }
        return String(actualValue).includes(String(expectedValue));
      case 'notContains':
        // Match SegmentService behavior: only match when field exists and doesn't contain substring
        // Missing fields (undefined/null) do NOT match
        if (actualValue === undefined || actualValue === null) {
          return false;
        }
        return !String(actualValue).includes(String(expectedValue));
      case 'greaterThan':
        // Numeric comparisons require field to exist
        if (actualValue === undefined || actualValue === null) {
          return false;
        }
        return Number(actualValue) > Number(expectedValue);
      case 'lessThan':
        // Numeric comparisons require field to exist
        if (actualValue === undefined || actualValue === null) {
          return false;
        }
        return Number(actualValue) < Number(expectedValue);
      case 'greaterThanOrEqual':
        // Numeric comparisons require field to exist
        if (actualValue === undefined || actualValue === null) {
          return false;
        }
        return Number(actualValue) >= Number(expectedValue);
      case 'lessThanOrEqual':
        // Numeric comparisons require field to exist
        if (actualValue === undefined || actualValue === null) {
          return false;
        }
        return Number(actualValue) <= Number(expectedValue);
      case 'exists':
        return actualValue !== undefined && actualValue !== null;
      case 'notExists':
        return actualValue === undefined || actualValue === null;
      default:
        throw new Error(`Unknown operator: ${operator}`);
    }
  }

  private static evaluateTransitionCondition(
    _condition: Prisma.JsonValue,
    _stepResult: StepResult,
    _execution: WorkflowExecutionWithRelations,
  ): boolean {
    // No custom transition conditions exist yet; only unconditional and branch transitions are followed
    return false;
  }
}
