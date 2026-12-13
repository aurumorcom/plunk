-- Bound the scheduled recovery scan without indexing legacy traffic.
CREATE INDEX "emails_stranded_smtp_claims_idx" ON "emails" ("updatedAt", "id")
WHERE "requiresAccountSmtp" AND "status" = 'SENDING' AND "sentAt" IS NULL;
