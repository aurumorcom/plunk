ALTER TABLE "email_accounts" ADD COLUMN "smtpAuthorizedAt" TIMESTAMP(3);
ALTER TABLE "domains" ADD COLUMN "accountSmtpPausedAt" TIMESTAMP(3);
ALTER TABLE "emails" ADD COLUMN "smtpWindowClosesAt" TIMESTAMP(3), ADD COLUMN "smtpAttemptCount" INTEGER NOT NULL DEFAULT 0;
