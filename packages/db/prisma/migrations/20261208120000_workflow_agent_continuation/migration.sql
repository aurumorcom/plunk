CREATE TYPE "WorkflowAgentOutcome" AS ENUM ('GENERATED', 'FAILED', 'TIMED_OUT', 'TRIGGER_FAILED', 'CANCELLED');

ALTER TABLE "workflow_step_executions"
  ADD COLUMN "agentDefinitionId" TEXT,
  ADD COLUMN "agentFallback" JSONB,
  ADD COLUMN "agentInvocation" JSONB,
  ADD COLUMN "agentTriggerAttempts" INTEGER NOT NULL DEFAULT 0,
  ADD COLUMN "agentNextAttemptAt" TIMESTAMP(3),
  ADD COLUMN "agentTriggerAcceptedAt" TIMESTAMP(3),
  ADD COLUMN "agentOutcome" "WorkflowAgentOutcome",
  ADD COLUMN "agentResult" JSONB;
