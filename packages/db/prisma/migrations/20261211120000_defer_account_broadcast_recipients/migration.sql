-- AlterTable
ALTER TABLE "campaigns" ADD COLUMN "accountBroadcastScanExhausted" BOOLEAN NOT NULL DEFAULT false;

-- CreateTable
CREATE TABLE "campaign_deferred_recipients" (
    "campaignId" TEXT NOT NULL,
    "contactId" TEXT NOT NULL,
    "retryAt" TIMESTAMP(3) NOT NULL,
    "reason" TEXT NOT NULL,

    CONSTRAINT "campaign_deferred_recipients_pkey" PRIMARY KEY ("campaignId", "contactId")
);

-- CreateIndex
CREATE INDEX "campaign_deferred_recipients_campaignId_retryAt_contactId_idx" ON "campaign_deferred_recipients"("campaignId", "retryAt", "contactId");

-- CreateIndex
CREATE INDEX "campaign_deferred_recipients_contactId_idx" ON "campaign_deferred_recipients"("contactId");

-- AddForeignKey
ALTER TABLE "campaign_deferred_recipients" ADD CONSTRAINT "campaign_deferred_recipients_campaignId_fkey" FOREIGN KEY ("campaignId") REFERENCES "campaigns"("id") ON DELETE CASCADE ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE "campaign_deferred_recipients" ADD CONSTRAINT "campaign_deferred_recipients_contactId_fkey" FOREIGN KEY ("contactId") REFERENCES "contacts"("id") ON DELETE CASCADE ON UPDATE CASCADE;
