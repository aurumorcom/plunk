import {Controller, Delete, Get, Middleware, Patch, Post} from '@overnightjs/core';
import type {NextFunction, Request, Response} from 'express';
import {AgentSchemas, CallbackSchemas, UtilitySchemas} from '@plunk/shared';

import {HttpException, NotAllowed} from '../exceptions/index.js';
import {requireAuth, requireEmailVerified} from '../middleware/auth.js';
import {AgentService} from '../services/AgentService.js';
import {MembershipService} from '../services/MembershipService.js';
import {CatchAsync} from '../utils/asyncHandler.js';

@Controller('agents')
export class Agents {
  @Get('')
  @Middleware([requireAuth, requireEmailVerified])
  @CatchAsync
  public async list(_req: Request, res: Response, _next: NextFunction) {
    return res.status(200).json(await AgentService.list(res.locals.auth.projectId));
  }

  @Get(':id')
  @Middleware([requireAuth, requireEmailVerified])
  @CatchAsync
  public async get(req: Request, res: Response, _next: NextFunction) {
    const {id} = UtilitySchemas.id.parse(req.params);
    return res.status(200).json(await AgentService.get(res.locals.auth.projectId, id));
  }

  @Post('')
  @Middleware([requireAuth, requireEmailVerified])
  @CatchAsync
  public async create(req: Request, res: Response, _next: NextFunction) {
    const auth = res.locals.auth;
    if (auth.type === 'jwt') await MembershipService.requireAdminAccess(auth.userId, auth.projectId);
    const parsed = AgentSchemas.create.safeParse(req.body);
    if (!parsed.success) throw new HttpException(422, 'INVALID_AGENT_CONFIG');
    return res.status(201).json(await AgentService.create(auth.projectId, parsed.data));
  }

  @Patch(':id')
  @Middleware([requireAuth, requireEmailVerified])
  @CatchAsync
  public async update(req: Request, res: Response, _next: NextFunction) {
    const auth = res.locals.auth;
    if (auth.type === 'jwt') await MembershipService.requireAdminAccess(auth.userId, auth.projectId);
    const {id} = UtilitySchemas.id.parse(req.params);
    const parsed = AgentSchemas.update.safeParse(req.body);
    if (!parsed.success) throw new HttpException(422, 'INVALID_AGENT_CONFIG');
    return res.status(200).json(await AgentService.update(auth.projectId, id, parsed.data));
  }

  @Delete(':id')
  @Middleware([requireAuth, requireEmailVerified])
  @CatchAsync
  public async remove(req: Request, res: Response, _next: NextFunction) {
    const auth = res.locals.auth;
    if (auth.type === 'jwt') await MembershipService.requireAdminAccess(auth.userId, auth.projectId);
    const {id} = UtilitySchemas.id.parse(req.params);
    await AgentService.remove(auth.projectId, id);
    return res.status(200).json({success: true});
  }
}

@Controller('callbacks')
export class AgentCallbacks {
  @Post('agents')
  @Middleware([])
  @CatchAsync
  public async handleAgentCallback(req: Request, res: Response, _next: NextFunction) {
    if (!req.is('application/json')) throw new NotAllowed('Callback content type must be application/json');
    const rawBody = (req as Request & {rawBody?: Buffer}).rawBody;
    if (!rawBody || rawBody.byteLength > 256 * 1024) throw new NotAllowed('Callback body is missing or exceeds 256 KB');
    const token = /^Bearer ([A-Za-z0-9_-]{43})$/.exec(req.header('authorization') ?? '')?.[1];
    if (!token) throw new NotAllowed('Callback credentials are required');
    const timestamp = req.header('x-plunk-timestamp');
    const signature = req.header('x-plunk-signature');
    if (!timestamp || !signature) throw new NotAllowed('Signed callback headers are required');
    AgentService.verifyCallbackProof(token, timestamp, signature, rawBody);
    const parsed = CallbackSchemas.agentReturn.safeParse(req.body);
    if (!parsed.success) throw new NotAllowed('Invalid Agent callback payload');
    return res.status(200).json(await AgentService.handleCallback(token, parsed.data));
  }
}
