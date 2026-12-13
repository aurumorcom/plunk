import {Controller, Delete, Get, Middleware, Patch, Post} from '@overnightjs/core';
import type {NextFunction, Request, Response} from 'express';
import {AgentSchemas, UtilitySchemas} from '@plunk/shared';

import {HttpException} from '../exceptions/index.js';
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
