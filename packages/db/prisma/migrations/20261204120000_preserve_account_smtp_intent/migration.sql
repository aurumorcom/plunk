ALTER TABLE "emails"
  ADD COLUMN "requiresAccountSmtp" BOOLEAN NOT NULL DEFAULT false,
  ADD COLUMN "smtpSubmissionStartedAt" TIMESTAMP(3),
  ADD COLUMN "smtpOutcome" TEXT;

UPDATE "emails"
SET "requiresAccountSmtp" = true
WHERE "sourceType" IN ('CAMPAIGN', 'WORKFLOW')
  AND ("emailAccountId" IS NOT NULL OR "rfcMessageId" IS NOT NULL);

-- Preserve transport intent through SET NULL and future attribution changes.
CREATE FUNCTION preserve_email_account_smtp_intent() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP = 'UPDATE' THEN
    NEW."requiresAccountSmtp" := NEW."requiresAccountSmtp" OR OLD."requiresAccountSmtp"
      OR (OLD."sourceType" IN ('CAMPAIGN', 'WORKFLOW') AND OLD."emailAccountId" IS NOT NULL);
  END IF;
  IF NEW."sourceType" IN ('CAMPAIGN', 'WORKFLOW') AND NEW."emailAccountId" IS NOT NULL THEN
    NEW."requiresAccountSmtp" := true;
  END IF;
  RETURN NEW;
END;
$$;

CREATE TRIGGER preserve_email_account_smtp_intent
BEFORE INSERT OR UPDATE OF "emailAccountId", "sourceType", "requiresAccountSmtp" ON "emails"
FOR EACH ROW EXECUTE FUNCTION preserve_email_account_smtp_intent();
