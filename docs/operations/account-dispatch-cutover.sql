-- Read-only inventory and containment check for a quiesced account-dispatch upgrade.
-- Run before applying holds and again after. Any BLOCKED row is a no-go.
-- CONTAINED is not approval: reconcile queue jobs and record dispositions separately.
WITH cold_runs AS (
  SELECT r.*, w."projectId"
  FROM workflow_executions r
  JOIN workflows w ON w.id = r."workflowId"
  WHERE r.status IN ('RUNNING', 'WAITING') AND (
    r."coldSenderBound" OR r."coldNextActionAt" IS NOT NULL OR r."coldPausedAt" IS NOT NULL
    OR EXISTS (SELECT 1 FROM workflow_steps s WHERE s."workflowId" = w.id AND s.type = 'SEND_EMAIL'
      AND jsonb_typeof(s.config) = 'object' AND s.config ?| ARRAY['delivery', 'version'])
    OR EXISTS (SELECT 1 FROM emails e WHERE e."workflowExecutionId" = r.id AND e."requiresAccountSmtp")
  )
), broadcasts AS (
  SELECT * FROM campaigns c
  WHERE c.status IN ('SCHEDULED', 'SENDING')
    AND (c."accountBroadcastConfig" IS NOT NULL
      OR EXISTS (SELECT 1 FROM emails e WHERE e."campaignId" = c.id AND e."requiresAccountSmtp"))
), inventory AS (
  SELECT r."projectId", 'WORKFLOW_RUN' AS kind, r.id, r.id AS "scopeId", r.status::text AS status,
    r."coldDeferReason" AS reason, r."coldNextActionAt" AS "dueAt", r."coldPausedAt" AS "pausedAt",
    CASE WHEN r."coldPausedAt" IS NOT NULL THEN 'CONTAINED' ELSE 'BLOCKED' END AS containment,
    jsonb_build_object('workflowId', r."workflowId", 'currentStepId', r."currentStepId", 'visits', (
      SELECT jsonb_agg(jsonb_build_object('id', v.id, 'stepId', v."stepId", 'status', v.status,
        'scheduledFor', v."scheduledFor", 'executeAfter', v."executeAfter", 'agentOutcome', v."agentOutcome",
        'callbackExpiresAt', v."callbackExpiresAt", 'error', v.error) ORDER BY v.id)
      FROM workflow_step_executions v WHERE v."executionId" = r.id AND
        (v."stepId" = r."currentStepId" OR v.status IN ('PENDING', 'SCHEDULED', 'RUNNING', 'WAITING'))
    )) AS details
  FROM cold_runs r
  UNION ALL
  SELECT c."projectId", 'BROADCAST', c.id, c.id, c.status::text, c."accountBroadcastReason",
    COALESCE(c."accountBroadcastNextAt", c."scheduledFor"), c."accountBroadcastPausedAt",
    CASE WHEN c."accountBroadcastPausedAt" IS NOT NULL THEN 'CONTAINED' ELSE 'BLOCKED' END,
    jsonb_build_object('scheduledFor', c."scheduledFor", 'nextAt', c."accountBroadcastNextAt",
      'cursor', c."accountBroadcastCursor", 'fanoutDone', c."accountBroadcastFanoutDone",
      'generationOutcome', g.outcome, 'generationReason', g.reason, 'generationDeadline', g.deadline)
  FROM broadcasts c LEFT JOIN campaign_generations g ON g."campaignId" = c.id
  UNION ALL
  SELECT e."projectId", 'SMTP_' || e."sourceType"::text, e.id, COALESCE(e."workflowExecutionId", e."campaignId"),
    e.status::text, e.error, e."scheduledFor", COALESCE(r."coldPausedAt", c."accountBroadcastPausedAt"),
    CASE
      WHEN e.status NOT IN ('PENDING', 'SCHEDULED', 'SENDING') THEN 'TERMINAL'
      WHEN e.status = 'SENDING' AND e."smtpOutcome" = 'AMBIGUOUS' THEN 'AMBIGUOUS_HOLD'
      WHEN e.status = 'SENDING' OR e."smtpSubmissionStartedAt" IS NOT NULL THEN 'BLOCKED'
      WHEN e."sourceType" = 'WORKFLOW' AND e."campaignId" IS NULL AND w."projectId" = e."projectId"
        AND r."contactId" = e."contactId" AND (r."coldPausedAt" IS NOT NULL OR r.status = 'CANCELLED') THEN 'CONTAINED'
      WHEN e."sourceType" = 'CAMPAIGN' AND e."workflowExecutionId" IS NULL AND c."projectId" = e."projectId"
        AND (c."accountBroadcastPausedAt" IS NOT NULL OR c.status = 'CANCELLED') THEN 'CONTAINED'
      ELSE 'BLOCKED'
    END,
    jsonb_build_object('outcome', e."smtpOutcome", 'attemptCount', e."smtpAttemptCount", 'claimedOrUpdatedAt', e."updatedAt",
      'submissionStartedAt', e."smtpSubmissionStartedAt", 'windowClosesAt', e."smtpWindowClosesAt",
      'workflowExecutionId', e."workflowExecutionId", 'campaignId', e."campaignId")
  FROM emails e
  LEFT JOIN workflow_executions r ON r.id = e."workflowExecutionId"
  LEFT JOIN workflows w ON w.id = r."workflowId"
  LEFT JOIN campaigns c ON c.id = e."campaignId"
  LEFT JOIN templates t ON t.id = e."templateId"
  WHERE (e."requiresAccountSmtp" OR (e."sourceType" <> 'INBOUND' AND (
    e."emailAccountId" IS NOT NULL OR e."rfcMessageId" IS NOT NULL OR e."campaignSenderAccountId" IS NOT NULL
    OR (e."sourceType" = 'CAMPAIGN' AND c."accountBroadcastConfig" IS NOT NULL) OR t.type = 'COLD'
  ))) AND e.status IN ('PENDING', 'SCHEDULED', 'SENDING', 'CANCELLED', 'FAILED')
)
SELECT * FROM inventory ORDER BY "projectId", kind, id;
