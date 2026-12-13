import {Controller, Middleware, Post} from '@overnightjs/core';
import type {NextFunction, Request, Response} from 'express';
import {CallbackSchemas} from '@plunk/shared';

import {NotAllowed} from '../exceptions/index.js';
import {AgentService} from '../services/AgentService.js';
import {CatchAsync} from '../utils/asyncHandler.js';

@Controller('callbacks')
export class Callbacks {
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
