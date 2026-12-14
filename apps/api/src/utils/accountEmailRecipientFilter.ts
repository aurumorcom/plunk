import type {Prisma} from '@plunk/db';

/** Subscription controls and durable feedback apply to all account-backed sends. */
export function accountEmailRecipientFilter(projectId: string): Prisma.ContactWhereInput {
  return {
    projectId,
    subscribed: true,
    emails: {
      none: {projectId, OR: [{bouncedAt: {not: null}}, {complainedAt: {not: null}}]},
    },
  };
}
