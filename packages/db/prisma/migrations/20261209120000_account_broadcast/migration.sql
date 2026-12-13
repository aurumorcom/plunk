-- CreateEnum
CREATE TYPE "CampaignGenerationOutcome" AS ENUM ('PENDING', 'GENERATED', 'FALLBACK', 'FAILED', 'CANCELLED');

-- AlterTable
ALTER TABLE "campaigns" ADD COLUMN     "accountBroadcastConfig" JSONB,
ADD COLUMN     "accountBroadcastCursor" TEXT,
ADD COLUMN     "accountBroadcastFanoutDone" BOOLEAN NOT NULL DEFAULT false,
ADD COLUMN     "accountBroadcastNextAt" TIMESTAMP(3),
ADD COLUMN     "accountBroadcastPausedAt" TIMESTAMP(3),
ADD COLUMN     "accountBroadcastReason" TEXT,
ADD COLUMN     "accountBroadcastSkipped" INTEGER NOT NULL DEFAULT 0;

-- AlterTable
ALTER TABLE "emails" ADD COLUMN "campaignSenderAccountId" TEXT;

-- Preserve one attributed Email per opt-in campaign/contact without constraining legacy broadcasts.
CREATE UNIQUE INDEX "emails_account_broadcast_recipient_key" ON "emails"("campaignId", "contactId")
WHERE "campaignSenderAccountId" IS NOT NULL;

-- CreateTable
CREATE TABLE "campaign_generations" (
    "campaignId" TEXT NOT NULL,
    "agentId" TEXT NOT NULL,
    "invocationKey" TEXT NOT NULL,
    "tokenHash" TEXT NOT NULL,
    "deadline" TIMESTAMP(3) NOT NULL,
    "attempts" INTEGER NOT NULL DEFAULT 0,
    "outcome" "CampaignGenerationOutcome" NOT NULL DEFAULT 'PENDING',
    "reason" TEXT,
    "eventId" TEXT,
    "subject" TEXT,
    "body" TEXT,
    "completedAt" TIMESTAMP(3),

    CONSTRAINT "campaign_generations_pkey" PRIMARY KEY ("campaignId")
);

-- CreateIndex
CREATE UNIQUE INDEX "campaign_generations_invocationKey_key" ON "campaign_generations"("invocationKey");

-- CreateIndex
CREATE UNIQUE INDEX "campaign_generations_tokenHash_key" ON "campaign_generations"("tokenHash");

-- CreateIndex
CREATE INDEX "campaigns_accountBroadcastNextAt_idx" ON "campaigns"("accountBroadcastNextAt");

-- AddForeignKey
ALTER TABLE "campaign_generations" ADD CONSTRAINT "campaign_generations_campaignId_fkey" FOREIGN KEY ("campaignId") REFERENCES "campaigns"("id") ON DELETE CASCADE ON UPDATE CASCADE;

