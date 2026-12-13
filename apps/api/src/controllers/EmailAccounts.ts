import {Controller, Delete, Get, Middleware, Patch, Post} from '@overnightjs/core';
import type {NextFunction, Request, Response} from 'express';
import {EmailAccountSchemas, UtilitySchemas} from '@plunk/shared';
import {z} from 'zod';

import {requireAuth, requireEmailVerified} from '../middleware/auth.js';
import {EmailAccountService} from '../services/EmailAccountService.js';
import {getMailboxDiagnostics} from '../services/MailboxDiagnosticsService.js';
import {EmailService} from '../services/EmailService.js';
import {NotAllowed, NotFound} from '../exceptions/index.js';
import {MembershipService} from '../services/MembershipService.js';
import {CatchAsync} from '../utils/asyncHandler.js';

@Controller('email-accounts')
export class EmailAccounts {
  @Get('')
  @Middleware([requireAuth, requireEmailVerified])
  @CatchAsync
  public async list(_req: Request, res: Response, _next: NextFunction) {
    return res.status(200).json(await EmailAccountService.list(res.locals.auth.projectId));
  }

  @Get(':id')
  @Middleware([requireAuth, requireEmailVerified])
  @CatchAsync
  public async get(req: Request, res: Response, _next: NextFunction) {
    const {id} = UtilitySchemas.id.parse(req.params);
    return res.status(200).json(await EmailAccountService.get(res.locals.auth.projectId, id));
  }

  @Get(':id/diagnostics')
  @Middleware([requireAuth, requireEmailVerified])
  @CatchAsync
  public async diagnostics(req: Request, res: Response, _next: NextFunction) {
    const auth = res.locals.auth;
    if (auth.type !== 'jwt') throw new NotAllowed('An authenticated project administrator must read mailbox diagnostics');
    await MembershipService.requireAdminAccess(auth.userId, auth.projectId);
    const {id} = UtilitySchemas.id.parse(req.params);
    res.set('Cache-Control', 'no-store');
    try {
      return res.status(200).json(await getMailboxDiagnostics(auth.projectId, id));
    } catch (error) {
      if (error instanceof NotFound) throw error;
      return res.status(503).json({error: 'MAILBOX_DIAGNOSTICS_UNAVAILABLE'});
    }
  }

  @Post('')
  @Middleware([requireAuth, requireEmailVerified])
  @CatchAsync
  public async create(req: Request, res: Response, _next: NextFunction) {
    const auth = res.locals.auth;
    if (auth.type === 'jwt') await MembershipService.requireAdminAccess(auth.userId, auth.projectId);
    const input = EmailAccountSchemas.create.parse(req.body);
    return res.status(201).json(await EmailAccountService.create(auth.projectId, input));
  }

  @Patch(':id')
  @Middleware([requireAuth, requireEmailVerified])
  @CatchAsync
  public async update(req: Request, res: Response, _next: NextFunction) {
    const auth = res.locals.auth;
    if (auth.type === 'jwt') await MembershipService.requireAdminAccess(auth.userId, auth.projectId);
    const {id} = UtilitySchemas.id.parse(req.params);
    return res.status(200).json(await EmailAccountService.update(auth.projectId, id, EmailAccountSchemas.update.parse(req.body),
      auth.type === 'jwt' ? auth.userId : null));
  }

  @Post(':id/probe')
  @Middleware([requireAuth, requireEmailVerified])
  @CatchAsync
  public async probe(req: Request, res: Response, _next: NextFunction) {
    const auth = res.locals.auth;
    if (auth.type === 'jwt') await MembershipService.requireAdminAccess(auth.userId, auth.projectId);
    const {id} = UtilitySchemas.id.parse(req.params);
    const {protocol} = EmailAccountSchemas.probe.parse(req.body);
    return res.status(200).json(await EmailAccountService.probe(auth.projectId, id, protocol));
  }

  @Post(':id/receipts/:receiptId/replay')
  @Middleware([requireAuth, requireEmailVerified])
  @CatchAsync
  public async replayReceipt(req: Request, res: Response, _next: NextFunction) {
    const auth = res.locals.auth;
    if (auth.type === 'jwt') await MembershipService.requireAdminAccess(auth.userId, auth.projectId);
    const {id} = UtilitySchemas.id.parse(req.params);
    const {id: receiptId} = UtilitySchemas.id.parse({id: req.params.receiptId});
    const result = await EmailAccountService.requestImapReplay(auth.projectId, id, receiptId, auth.type === 'jwt' ? auth.userId : null);
    return res.status(202).json(result);
  }

  @Post('domains/:id/smtp-pause')
  @Middleware([requireAuth, requireEmailVerified])
  @CatchAsync
  public async setSmtpDomainPause(req: Request, res: Response, _next: NextFunction) {
    const auth = res.locals.auth;
    if (auth.type !== 'jwt') throw new NotAllowed('An authenticated project administrator must change the SMTP domain pause');
    await MembershipService.requireAdminAccess(auth.userId, auth.projectId);
    const {id} = UtilitySchemas.id.parse(req.params);
    const {paused} = z.object({paused: z.boolean()}).parse(req.body);
    return res.status(200).json(await EmailAccountService.setSmtpDomainPause(auth.projectId, id, paused, auth.userId));
  }

  @Post(':id/authorize-smtp-sender')
  @Middleware([requireAuth, requireEmailVerified])
  @CatchAsync
  public async authorizeSmtpSender(req: Request, res: Response, _next: NextFunction) {
    const auth = res.locals.auth;
    if (auth.type !== 'jwt') throw new NotAllowed('An authenticated project administrator must attest to sender authorization');
    await MembershipService.requireAdminAccess(auth.userId, auth.projectId);
    const {id} = UtilitySchemas.id.parse(req.params);
    return res.status(200).json(await EmailAccountService.authorizeSmtpSender(auth.projectId, id, auth.userId));
  }

  @Post(':id/smtp-submissions/:emailId/close')
  @Middleware([requireAuth, requireEmailVerified])
  @CatchAsync
  public async closeSmtpSubmission(req: Request, res: Response, _next: NextFunction) {
    const auth = res.locals.auth;
    if (auth.type !== 'jwt') throw new NotAllowed('An authenticated project administrator must close held submissions');
    await MembershipService.requireAdminAccess(auth.userId, auth.projectId);
    const {id} = UtilitySchemas.id.parse(req.params);
    const {id: emailId} = UtilitySchemas.id.parse({id: req.params.emailId});
    return res.status(200).json(await EmailService.closeHeldAccountDispatch(auth.projectId, id, emailId, auth.userId));
  }

  @Delete(':id')
  @Middleware([requireAuth, requireEmailVerified])
  @CatchAsync
  public async remove(req: Request, res: Response, _next: NextFunction) {
    const auth = res.locals.auth;
    if (auth.type === 'jwt') await MembershipService.requireAdminAccess(auth.userId, auth.projectId);
    const {id} = UtilitySchemas.id.parse(req.params);
    await EmailAccountService.remove(auth.projectId, id);
    return res.status(200).json({success: true});
  }
}
