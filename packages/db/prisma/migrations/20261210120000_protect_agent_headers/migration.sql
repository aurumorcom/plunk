BEGIN;

-- Discard previously exposed credentials; operators must supply fresh values.
UPDATE agents SET headers = to_jsonb('replacement-required'::text), "updatedAt" = CURRENT_TIMESTAMP
WHERE headers IS NOT NULL AND headers NOT IN ('null'::jsonb, '{}'::jsonb);
UPDATE agents SET headers = NULL WHERE headers IN ('null'::jsonb, '{}'::jsonb);

ALTER TABLE agents ADD CONSTRAINT agents_headers_protected CHECK (
  headers IS NULL OR (jsonb_typeof(headers) = 'string' AND (
    headers #>> '{}' = 'replacement-required' OR
    headers #>> '{}' ~ '^v1[.][A-Za-z0-9_-]{16}[.][A-Za-z0-9_-]{22}[.][A-Za-z0-9_-]+$'
  ))
);

COMMIT;
