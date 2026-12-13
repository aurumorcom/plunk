ALTER TABLE "workflow_executions"
  ADD COLUMN "coldPausedAt" TIMESTAMP(3),
  ADD COLUMN "coldNextActionAt" TIMESTAMP(3),
  ADD COLUMN "coldDeferReason" TEXT,
  ADD COLUMN "coldSenderBound" BOOLEAN NOT NULL DEFAULT false;

CREATE INDEX "workflow_executions_coldPausedAt_coldNextActionAt_idx"
  ON "workflow_executions" ("coldPausedAt", "coldNextActionAt");
