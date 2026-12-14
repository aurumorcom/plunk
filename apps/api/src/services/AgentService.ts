import {Prisma, type Agent} from '@plunk/db';
import {CallbackSchemas} from '@plunk/shared';
import {createCipheriv, createDecipheriv, createHash, createHmac, randomBytes, randomUUID, timingSafeEqual} from 'node:crypto';
import sanitizeHtml from 'sanitize-html';

import {AGENTS_ENABLED, API_URI, JWT_SECRET} from '../app/constants.js';
import {prisma} from '../database/prisma.js';
import {HttpException, NotAllowed, NotFound} from '../exceptions/index.js';

const tokenHash = (token: string) => createHash('sha256').update(token).digest('hex');
export type AgentCallback = ReturnType<typeof CallbackSchemas.agentReturn.parse>;
export type AgentContent = {subject: string; body: string};
export type WorkflowAgentInvocation = {
  contact: {id: string; email: string};
  sender: {email: string; name: string; ownerEmail: string};
  emailAccount: {emailAccountId: string; from: string; fromName: string | null; replyTo: string | null};
  sequence: {workflowId: string; executionId: string; stepId: string};
};
export type AgentEndpoint = Pick<Agent, 'id' | 'projectId' | 'url' | 'headers'>;
const envelope = /^v1\.([A-Za-z0-9_-]{16})\.([A-Za-z0-9_-]{22})\.([A-Za-z0-9_-]+)$/;
const safeAgent = ({id, projectId, name, description, type, url, timeoutSeconds, createdAt, updatedAt, headers}: Agent) => ({
  id, projectId, name, description, type, url, timeoutSeconds, createdAt, updatedAt,
  headers: null,
  headerStatus: headers === null ? 'NONE' as const : typeof headers === 'string' && envelope.test(headers)
    ? 'CONFIGURED' as const : 'REPLACEMENT_REQUIRED' as const,
});

function headerKey() {
  const value = process.env.AGENT_HEADER_ENCRYPTION_KEY;
  if (!value || !/^[0-9a-f]{64}$/i.test(value)) throw new HttpException(503, 'AGENT_HEADER_KEY_UNAVAILABLE');
  return Buffer.from(value, 'hex');
}

const headerAad = ({id, projectId, url}: Omit<AgentEndpoint, 'headers'>) =>
  Buffer.from(JSON.stringify(['plunk:agent-headers:v1', id, projectId, url]));

function protectHeaders(endpoint: Omit<AgentEndpoint, 'headers'>, headers: Record<string, string>) {
  const entries = Object.entries(headers);
  if (!entries.length) return Prisma.DbNull;
  const names = new Set(entries.map(([name]) => name.toLowerCase()));
  if (entries.length > 32 || names.size !== entries.length || entries.some(([name, value]) =>
    name.length > 128 || !/^[!#$%&'*+.^_`|~0-9A-Za-z-]+$/.test(name) ||
    typeof value !== 'string' || value.length > 8192 || /[^\x20-\x7e]/.test(value))) {
    throw new HttpException(400, 'INVALID_AGENT_HEADERS');
  }
  const iv = randomBytes(12);
  const cipher = createCipheriv('aes-256-gcm', headerKey(), iv).setAAD(headerAad(endpoint));
  const ciphertext = Buffer.concat([cipher.update(JSON.stringify(headers), 'utf8'), cipher.final()]);
  return ['v1', iv, cipher.getAuthTag(), ciphertext].map(part => typeof part === 'string' ? part : part.toString('base64url')).join('.');
}

function invocationHeaders(agent: AgentEndpoint): Record<string, string> {
  if (agent.headers === null) return {};
  const match = typeof agent.headers === 'string' ? envelope.exec(agent.headers) : null;
  if (!match) throw new Error('AGENT_HEADER_REPLACEMENT_REQUIRED');
  const [, iv, tag, ciphertext] = match;
  const decipher = createDecipheriv('aes-256-gcm', headerKey(), Buffer.from(iv!, 'base64url'))
    .setAAD(headerAad(agent)).setAuthTag(Buffer.from(tag!, 'base64url'));
  return JSON.parse(Buffer.concat([decipher.update(Buffer.from(ciphertext!, 'base64url')), decipher.final()]).toString('utf8')) as Record<string, string>;
}

export class AgentService {
  static async list(projectId: string) {
    const agents = await prisma.agent.findMany({where: {projectId}, orderBy: {createdAt: 'desc'}});
    return agents.map(safeAgent);
  }

  static async get(projectId: string, id: string) {
    const agent = await prisma.agent.findFirst({where: {projectId, id}});
    if (!agent) throw new NotFound('Agent');
    return safeAgent(agent);
  }

  static async create(projectId: string, {headers, ...data}: {name: string; description?: string; url: string; headers?: Record<string, string>; timeoutSeconds?: number}) {
    const endpoint = {id: randomUUID(), projectId, url: data.url};
    const protectedHeaders = headers === undefined ? Prisma.DbNull : protectHeaders(endpoint, headers);
    const agent = await prisma.agent.create({data: {...data, ...endpoint, headers: protectedHeaders}}).catch(() => {
      // Prisma errors may include write arguments; do not propagate credential envelopes.
      throw new HttpException(503, 'AGENT_CONFIGURATION_WRITE_FAILED');
    });
    return safeAgent(agent);
  }

  static async update(projectId: string, id: string, {headers, ...data}: {name?: string; description?: string; url?: string; headers?: Record<string, string>; timeoutSeconds?: number}) {
    const agent = await prisma.agent.findFirst({where: {projectId, id}, select: {url: true, headers: true, updatedAt: true}});
    if (!agent) throw new NotFound('Agent');
    const url = data.url ?? agent.url;
    if (url !== agent.url && agent.headers !== null && headers === undefined) {
      throw new HttpException(409, 'AGENT_HEADER_REPLACEMENT_REQUIRED');
    }
    const protectedHeaders = headers === undefined ? undefined : protectHeaders({id, projectId, url}, headers);
    const updated = await prisma.agent.updateMany({where: {id, projectId, updatedAt: agent.updatedAt, url: agent.url},
      data: {...data, ...(protectedHeaders === undefined ? {} : {headers: protectedHeaders})}}).catch(() => {
      throw new HttpException(503, 'AGENT_CONFIGURATION_WRITE_FAILED');
    });
    if (!updated.count) throw new HttpException(409, 'AGENT_CONFIGURATION_CHANGED');
    return this.get(projectId, id);
  }

  /** Stable across retries and restarts; the database stores only the proof's hash. */
  static callbackCredential(scope: string, projectId: string, invocationKey: string) {
    const token = createHmac('sha256', JWT_SECRET)
      .update(JSON.stringify(['plunk:agent-callback:v1', scope, projectId, invocationKey])).digest('base64url');
    return {token, hash: tokenHash(token)};
  }

  /** Single HTTP attempt; the caller owns durable claims, retries and terminal state. */
  static async postInvocation(agent: AgentEndpoint, input: {
    idempotencyKey: string; token: string; timeoutMs: number; context: Record<string, unknown>;
    metadata: Record<string, string>;
  }): Promise<'ACCEPTED' | 'RETRY' | 'REJECTED'> {
    if (!AGENTS_ENABLED || input.timeoutMs <= 0) return 'REJECTED';
    const payload = {
      version: 1,
      ...input.context,
      webhook: {url: `${API_URI.replace(/\/$/, '')}/callbacks/agents`, headers: {Authorization: `Bearer ${input.token}`},
        metadata: input.metadata, events: ['completed', 'failed', 'cancelled']},
      idempotencyKey: input.idempotencyKey,
    };
    let headers: Record<string, string>;
    try {
      headers = Object.fromEntries(Object.entries(invocationHeaders(agent))
        .filter(([name]) => !['idempotency-key', 'content-type'].includes(name.toLowerCase())));
    } catch {
      // No unauthenticated downgrade or retry with plaintext on missing, invalid or stale keys.
      return 'REJECTED';
    }
    try {
      // The runtime calls this service; load it only for dispatch.
      const {WorkflowExecutionService} = await import('./WorkflowExecutionService.js');
      const response = await WorkflowExecutionService.safeExternalFetch(agent.url, {method: 'POST',
        headers: {...headers, 'content-type': 'application/json', 'idempotency-key': input.idempotencyKey},
        body: JSON.stringify(payload), signal: AbortSignal.timeout(input.timeoutMs)});
      await response.body?.cancel().catch(() => {});
      if (response.ok) return 'ACCEPTED';
      return response.status === 408 || response.status === 429 || response.status >= 500 ? 'RETRY' : 'REJECTED';
    } catch {
      // Never persist/log endpoint errors, headers or response bodies.
      return 'RETRY';
    }
  }

  static async remove(projectId: string, id: string) {
    const agent = await prisma.agent.findFirst({where: {projectId, id}});
    if (!agent) throw new NotFound('Agent');
    await prisma.agent.delete({where: {id}});
  }


  static verifyCallbackProof(token: string, timestamp: string, signature: string, rawBody: Buffer) {
    if (!/^\d{1,12}$/.test(timestamp) || Math.abs(Date.now() / 1000 - Number(timestamp)) > 300) {
      throw new NotAllowed('Callback timestamp outside replay window');
    }
    const hex = /^(?:sha256=)?([0-9a-f]{64})$/i.exec(signature)?.[1];
    if (!hex) throw new NotAllowed('Invalid callback signature');
    const expected = createHmac('sha256', token).update(`${timestamp}.`).update(rawBody).digest();
    const received = Buffer.from(hex, 'hex');
    if (received.length !== expected.length || !timingSafeEqual(received, expected)) throw new NotAllowed('Invalid callback signature');
  }

  static validateContent(subject: string, body: string): AgentContent {
    const cleanBody = sanitizeHtml(body, {allowProtocolRelative: false}).trim();
    if (!subject.trim() || subject.length > 998 || /[\u0000-\u001f\u007f]/.test(subject) ||
      !cleanBody || body.length > 200000 || cleanBody.length > 200000) {
      throw new NotAllowed('Generated content is invalid');
    }
    return {subject: subject.trim(), body: cleanBody};
  }

  static async handleCallback(token: string, payload: AgentCallback) {
    if (!AGENTS_ENABLED) throw new NotAllowed('Agent callbacks are disabled');
    const hash = tokenHash(token);
    const execution = await prisma.workflowStepExecution.findUnique({where: {callbackTokenHash: hash}});
    const generation = execution ? null : await prisma.campaignGeneration.findUnique({where: {tokenHash: hash}});
    if (!execution && !generation) throw new NotFound('Callback token');
    if (payload.success !== (payload.type === 'completed')) throw new NotAllowed('Inconsistent callback outcome');
    const content = payload.success ? this.validateContent(payload.data?.subject ?? '', payload.data?.body ?? '') : null;
    if (generation) {
      const {CampaignService} = await import('./CampaignService.js');
      return CampaignService.acceptGenerationCallback(generation, payload, content);
    }
    if (!execution) throw new NotFound('Callback token');
    if (execution.agentDefinitionId) {
      const {WorkflowExecutionService} = await import('./WorkflowExecutionService.js');
      return WorkflowExecutionService.acceptAgentCallback(execution, hash, payload, content);
    }

    // Keep already-issued legacy callbacks on their original lifecycle.
    if (execution.callbackTerminalAt) {
      if (execution.callbackEventId === payload.eventId && execution.callbackIdempotencyKey === payload.idempotencyKey) {
        return {acknowledged: true, duplicate: true};
      }
      throw new NotAllowed('Conflicting callback for terminal execution');
    }
    if (!execution.callbackExpiresAt || execution.callbackExpiresAt < new Date()) throw new NotFound('Callback token');
    const output = content ?? {error: 'AGENT_GENERATION_FAILED', type: payload.type};
    const result = await prisma.workflowStepExecution.updateMany({
      where: {id: execution.id, status: {in: ['RUNNING', 'WAITING']},
        execution: {status: {in: ['RUNNING', 'WAITING']}, workflow: {project: {disabled: false}}},
        callbackTokenHash: tokenHash(token), callbackTerminalAt: null, callbackExpiresAt: {gt: new Date()}},
      data: {status: payload.success ? 'COMPLETED' : 'FAILED', output, error: payload.success ? null : 'AGENT_GENERATION_FAILED', callbackTerminalAt: new Date(), callbackEventId: payload.eventId, callbackIdempotencyKey: payload.idempotencyKey, completedAt: new Date()},
    });
    if (!result.count) {
      const current = await prisma.workflowStepExecution.findUnique({where: {id: execution.id}});
      if (current?.callbackEventId === payload.eventId && current.callbackIdempotencyKey === payload.idempotencyKey) {
        return {acknowledged: true, duplicate: true};
      }
      throw new NotAllowed('Callback execution expired or reached another terminal outcome');
    }
    return {acknowledged: true};
  }
}
