-- Project-scoped SMTP/IMAP sender identities, agents, callback state, and durable IMAP receipts.
CREATE TYPE "EmailAccountStatus" AS ENUM ('REQUIRES_SETUP', 'VERIFYING', 'ACTIVE', 'PAUSED', 'AUTH_ERROR', 'CONNECTION_ERROR', 'ERROR');
CREATE TYPE "AgentType" AS ENUM ('WEBHOOK', 'DIRECT');
CREATE TYPE "InboundReceiptStatus" AS ENUM ('DISCOVERED', 'PROCESSING', 'PROCESSED', 'IGNORED', 'QUARANTINED');
ALTER TYPE "TemplateType" ADD VALUE IF NOT EXISTS 'COLD';

CREATE TABLE "email_accounts" (
  "id" TEXT NOT NULL,
  "from" TEXT NOT NULL,
  "fromName" TEXT,
  "replyTo" TEXT,
  "provider" TEXT NOT NULL DEFAULT 'SMTP_IMAP',
  "dailyLimit" INTEGER,
  "status" "EmailAccountStatus" NOT NULL DEFAULT 'REQUIRES_SETUP',
  "statusReason" TEXT,
  "smtpConfig" JSONB,
  "imapConfig" JSONB,
  "smtpCredentialCiphertext" TEXT,
  "smtpCredentialKeyVersion" TEXT,
  "imapCredentialCiphertext" TEXT,
  "imapCredentialKeyVersion" TEXT,
  "smtpVerifiedAt" TIMESTAMP(3),
  "imapVerifiedAt" TIMESTAMP(3),
  "inboundEnabled" BOOLEAN NOT NULL DEFAULT true,
  "projectId" TEXT NOT NULL,
  "userId" TEXT NOT NULL,
  "domainId" TEXT NOT NULL,
  "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
  "updatedAt" TIMESTAMP(3) NOT NULL,
  CONSTRAINT "email_accounts_pkey" PRIMARY KEY ("id")
);
CREATE TABLE "agents" (
  "id" TEXT NOT NULL,
  "name" TEXT NOT NULL,
  "description" TEXT,
  "type" "AgentType" NOT NULL DEFAULT 'WEBHOOK',
  "url" TEXT NOT NULL,
  "headers" JSONB,
  "timeoutSeconds" INTEGER NOT NULL DEFAULT 1800,
  "projectId" TEXT NOT NULL,
  "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
  "updatedAt" TIMESTAMP(3) NOT NULL,
  CONSTRAINT "agents_pkey" PRIMARY KEY ("id")
);
CREATE TABLE "email_account_sync_states" (
  "id" TEXT NOT NULL,
  "emailAccountId" TEXT NOT NULL,
  "folder" TEXT NOT NULL DEFAULT 'INBOX',
  "uidValidity" TEXT,
  "lastContiguousProcessedUid" BIGINT NOT NULL DEFAULT 0,
  "lastSuccessfulScanAt" TIMESTAMP(3),
  "nextReconciliationAt" TIMESTAMP(3),
  "leaseExpiresAt" TIMESTAMP(3),
  "leaseGeneration" INTEGER NOT NULL DEFAULT 0,
  "status" TEXT NOT NULL DEFAULT 'READY',
  "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
  "updatedAt" TIMESTAMP(3) NOT NULL,
  CONSTRAINT "email_account_sync_states_pkey" PRIMARY KEY ("id")
);
CREATE TABLE "inbound_message_receipts" (
  "id" TEXT NOT NULL,
  "emailAccountId" TEXT NOT NULL,
  "folder" TEXT NOT NULL,
  "uidValidity" TEXT NOT NULL,
  "uid" BIGINT NOT NULL,
  "providerMessageId" TEXT,
  "status" "InboundReceiptStatus" NOT NULL DEFAULT 'DISCOVERED',
  "retryCount" INTEGER NOT NULL DEFAULT 0,
  "errorCategory" TEXT,
  "emailId" TEXT,
  "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
  "updatedAt" TIMESTAMP(3) NOT NULL,
  CONSTRAINT "inbound_message_receipts_pkey" PRIMARY KEY ("id")
);
ALTER TABLE "contacts" ADD COLUMN "userId" TEXT;
ALTER TABLE "workflow_steps" ADD COLUMN "agentId" TEXT;
ALTER TABLE "workflow_executions" ADD COLUMN "emailAccountId" TEXT;
ALTER TABLE "workflow_step_executions" ADD COLUMN "callbackTokenHash" TEXT;
ALTER TABLE "workflow_step_executions" ADD COLUMN "callbackExpiresAt" TIMESTAMP(3);
ALTER TABLE "workflow_step_executions" ADD COLUMN "callbackEventId" TEXT;
ALTER TABLE "workflow_step_executions" ADD COLUMN "callbackTerminalAt" TIMESTAMP(3);
ALTER TABLE "workflow_step_executions" ADD COLUMN "callbackIdempotencyKey" TEXT;
ALTER TABLE "emails" ADD COLUMN "emailAccountId" TEXT;
ALTER TABLE "emails" ADD COLUMN "agentId" TEXT;
ALTER TABLE "emails" ADD COLUMN "rfcMessageId" TEXT;
ALTER TABLE "emails" ADD COLUMN "providerQueueId" TEXT;

CREATE UNIQUE INDEX "email_accounts_projectId_from_key" ON "email_accounts"("projectId", "from");
CREATE INDEX "email_accounts_projectId_status_idx" ON "email_accounts"("projectId", "status");
CREATE INDEX "email_accounts_userId_status_idx" ON "email_accounts"("userId", "status");
CREATE INDEX "email_accounts_domainId_idx" ON "email_accounts"("domainId");
CREATE INDEX "agents_projectId_idx" ON "agents"("projectId");
CREATE UNIQUE INDEX "email_account_sync_states_emailAccountId_folder_key" ON "email_account_sync_states"("emailAccountId", "folder");
CREATE INDEX "email_account_sync_states_status_nextReconciliationAt_idx" ON "email_account_sync_states"("status", "nextReconciliationAt");
CREATE UNIQUE INDEX "inbound_message_receipts_emailAccountId_folder_uidValidity_uid_key" ON "inbound_message_receipts"("emailAccountId", "folder", "uidValidity", "uid");
CREATE UNIQUE INDEX "inbound_message_receipts_emailId_key" ON "inbound_message_receipts"("emailId");
CREATE INDEX "inbound_message_receipts_status_createdAt_idx" ON "inbound_message_receipts"("status", "createdAt");
CREATE INDEX "contacts_projectId_userId_idx" ON "contacts"("projectId", "userId");
CREATE INDEX "workflow_steps_agentId_idx" ON "workflow_steps"("agentId");
CREATE INDEX "workflow_executions_emailAccountId_status_idx" ON "workflow_executions"("emailAccountId", "status");
CREATE UNIQUE INDEX "workflow_step_executions_callbackTokenHash_key" ON "workflow_step_executions"("callbackTokenHash");
CREATE INDEX "workflow_step_executions_status_callbackExpiresAt_idx" ON "workflow_step_executions"("status", "callbackExpiresAt");
CREATE INDEX "emails_emailAccountId_sentAt_idx" ON "emails"("emailAccountId", "sentAt");
CREATE INDEX "emails_agentId_idx" ON "emails"("agentId");
CREATE UNIQUE INDEX "emails_rfcMessageId_key" ON "emails"("rfcMessageId");

ALTER TABLE "email_accounts" ADD CONSTRAINT "email_accounts_projectId_fkey" FOREIGN KEY ("projectId") REFERENCES "projects"("id") ON DELETE CASCADE ON UPDATE CASCADE;
ALTER TABLE "email_accounts" ADD CONSTRAINT "email_accounts_userId_fkey" FOREIGN KEY ("userId") REFERENCES "users"("id") ON DELETE CASCADE ON UPDATE CASCADE;
ALTER TABLE "email_accounts" ADD CONSTRAINT "email_accounts_domainId_fkey" FOREIGN KEY ("domainId") REFERENCES "domains"("id") ON DELETE RESTRICT ON UPDATE CASCADE;
ALTER TABLE "agents" ADD CONSTRAINT "agents_projectId_fkey" FOREIGN KEY ("projectId") REFERENCES "projects"("id") ON DELETE CASCADE ON UPDATE CASCADE;
ALTER TABLE "email_account_sync_states" ADD CONSTRAINT "email_account_sync_states_emailAccountId_fkey" FOREIGN KEY ("emailAccountId") REFERENCES "email_accounts"("id") ON DELETE CASCADE ON UPDATE CASCADE;
ALTER TABLE "inbound_message_receipts" ADD CONSTRAINT "inbound_message_receipts_emailAccountId_fkey" FOREIGN KEY ("emailAccountId") REFERENCES "email_accounts"("id") ON DELETE CASCADE ON UPDATE CASCADE;
ALTER TABLE "inbound_message_receipts" ADD CONSTRAINT "inbound_message_receipts_emailId_fkey" FOREIGN KEY ("emailId") REFERENCES "emails"("id") ON DELETE SET NULL ON UPDATE CASCADE;
ALTER TABLE "contacts" ADD CONSTRAINT "contacts_userId_fkey" FOREIGN KEY ("userId") REFERENCES "users"("id") ON DELETE SET NULL ON UPDATE CASCADE;
ALTER TABLE "workflow_steps" ADD CONSTRAINT "workflow_steps_agentId_fkey" FOREIGN KEY ("agentId") REFERENCES "agents"("id") ON DELETE SET NULL ON UPDATE CASCADE;
ALTER TABLE "workflow_executions" ADD CONSTRAINT "workflow_executions_emailAccountId_fkey" FOREIGN KEY ("emailAccountId") REFERENCES "email_accounts"("id") ON DELETE SET NULL ON UPDATE CASCADE;
ALTER TABLE "emails" ADD CONSTRAINT "emails_emailAccountId_fkey" FOREIGN KEY ("emailAccountId") REFERENCES "email_accounts"("id") ON DELETE SET NULL ON UPDATE CASCADE;
ALTER TABLE "emails" ADD CONSTRAINT "emails_agentId_fkey" FOREIGN KEY ("agentId") REFERENCES "agents"("id") ON DELETE SET NULL ON UPDATE CASCADE;
