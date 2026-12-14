import {Server} from '@overnightjs/core';
import {readFileSync} from 'node:fs';
import cookies from 'cookie-parser';
import type {ErrorRequestHandler} from 'express';
import request from 'supertest';
import {afterEach, describe, expect, it, vi} from 'vitest';

import {factories, getPrismaClient} from '../../../../../test/helpers';
import {HttpException} from '../../exceptions/index.js';
import {jwt} from '../../middleware/auth.js';
import {AgentService, type AgentEndpoint} from '../../services/AgentService.js';
import {WorkflowExecutionService} from '../../services/WorkflowExecutionService.js';
import {Agents} from '../../controllers/Agents.js';
import express from 'express';

const prisma = getPrismaClient();

class OperationsApi extends Server {
  constructor() {
    super();
    this.app.use(cookies());
    this.app.use(express.json());
    this.addControllers([new Agents()]);
    const errors: ErrorRequestHandler = (error, _req, res, _next) => {
      res.status(error instanceof HttpException ? error.code : 500).json({error: error.message});
    };
    this.app.use(errors);
  }
  get application() { return this.app; }
}

afterEach(() => vi.unstubAllEnvs());

describe('Agent headers', () => {
  it('replaces existing plaintext without silently turning authenticated Agents into headerless Agents', async () => {
    const sql = readFileSync(new URL('../../../../../packages/db/prisma/migrations/20261210120000_protect_agent_headers/migration.sql', import.meta.url), 'utf8');
    const statements = sql.replace(/^--.*$/gm, '').split(';').map(line => line.trim())
      .filter(line => line && line !== 'BEGIN' && line !== 'COMMIT');
    await prisma.$transaction(async tx => {
      await tx.$executeRaw`CREATE TEMP TABLE agents (id integer, headers jsonb, "updatedAt" timestamp) ON COMMIT DROP`;
      await tx.$executeRaw`INSERT INTO agents VALUES (1, '{"Authorization":"synthetic-legacy"}', NULL), (2, '{}', NULL), (3, NULL, NULL), (4, 'null', NULL)`;
      for (const statement of statements) await tx.$executeRawUnsafe(statement);
      expect(await tx.$queryRaw`SELECT id, headers FROM agents ORDER BY id`).toEqual([
        {id: 1, headers: 'replacement-required'}, {id: 2, headers: null}, {id: 3, headers: null}, {id: 4, headers: null},
      ]);
    });
  });

  it('encrypts Agent headers, rejects legacy or unavailable credentials, and supports scoped replacement and revocation', async () => {
    vi.stubEnv('AGENT_HEADER_ENCRYPTION_KEY', 'ab'.repeat(32));
    const {project, user} = await factories.createUserWithProject();
    const {project: foreign} = await factories.createUserWithProject();
    const secret = 'synthetic-only-header';
    const draft = {name: 'Synthetic Agent', url: 'https://agent.fixture.test', headers: {Authorization: secret}};
    const response = await AgentService.create(project.id, draft);
    const {id} = response;
    const load = () => prisma.agent.findUniqueOrThrow({where: {id}});
    const row = await load();
    expect(row.headers).toMatch(/^v1\./);
    expect(JSON.stringify(row)).not.toContain(secret);
    for (const view of [response, await AgentService.get(project.id, id), (await AgentService.list(project.id))[0]]) {
      expect(view).toMatchObject({headers: null, headerStatus: 'CONFIGURED'});
      for (const hidden of [secret, 'Authorization', String(row.headers)]) expect(JSON.stringify(view)).not.toContain(hidden);
    }
    const app = request(new OperationsApi().application);
    const auth = {Cookie: `next_token=${jwt.sign(user.id)}`, 'X-Project-Id': project.id};
    const apiView = await app.get(`/agents/${id}`).set(auth).expect(200);
    expect(apiView.body).toMatchObject({headers: null, headerStatus: 'CONFIGURED'});
    expect(apiView.text).not.toContain(String(row.headers));
    const invalid = await app.patch(`/agents/${id}`).set(auth).send({headers: {[secret]: 42}}).expect(422);
    expect(invalid.text).not.toContain(secret);
    await expect(AgentService.update(foreign.id, id, {headers: {}})).rejects.toMatchObject({code: 404});
    await expect(AgentService.update(project.id, id, {url: 'https://different.fixture.test'})).rejects.toThrow('REPLACEMENT_REQUIRED');
    await expect(prisma.agent.update({where: {id}, data: {headers: draft.headers}})).rejects.toThrow();
    const fetch = vi.spyOn(WorkflowExecutionService, 'safeExternalFetch').mockResolvedValue(new Response(null, {status: 202}));
    const invoke = (endpoint: AgentEndpoint) => AgentService.postInvocation(endpoint, {
      idempotencyKey: 'synthetic-invocation', token: 'synthetic-proof', timeoutMs: 100, context: {}, metadata: {},
    });
    try {
      await expect(invoke(row)).resolves.toBe('ACCEPTED');
      expect(fetch.mock.calls[0]?.[1].headers).toMatchObject({Authorization: secret});
      expect(String(fetch.mock.calls[0]?.[1].body)).not.toContain(secret);
      fetch.mockClear();
      for (const unusable of [{...row, headers: draft.headers}, {...row, headers: 'replacement-required'},
        {...row, projectId: foreign.id}, {...row, url: 'https://different.fixture.test'}]) {
        await expect(invoke(unusable)).resolves.toBe('REJECTED');
      }
      vi.stubEnv('AGENT_HEADER_ENCRYPTION_KEY', undefined);
      await expect(invoke(row)).resolves.toBe('REJECTED');
      await expect(AgentService.create(project.id, draft)).rejects.toThrow('AGENT_HEADER_KEY_UNAVAILABLE');
      vi.stubEnv('AGENT_HEADER_ENCRYPTION_KEY', 'cd'.repeat(32));
      await expect(invoke(row)).resolves.toBe('REJECTED');
      expect(fetch).not.toHaveBeenCalled();
      await prisma.agent.update({where: {id}, data: {headers: 'replacement-required'}});
      expect(await AgentService.get(project.id, id)).toMatchObject({headerStatus: 'REPLACEMENT_REQUIRED'});
      await AgentService.update(project.id, id, {headers: {Authorization: 'rotated-fixture'}});
      expect((await load()).headers).not.toEqual(row.headers);
      await expect(invoke(await load())).resolves.toBe('ACCEPTED');
      expect(fetch.mock.calls[0]?.[1].headers).toMatchObject({Authorization: 'rotated-fixture'});
      expect(await AgentService.update(project.id, id, {headers: {}})).toMatchObject({headerStatus: 'NONE'});
      await expect(invoke(await load())).resolves.toBe('ACCEPTED');
      expect(fetch.mock.calls[1]?.[1].headers).not.toHaveProperty('Authorization');
    } finally {
      fetch.mockRestore();
    }
  });});
