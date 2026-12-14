# Controlled SMTP dispatch fixture

Run this only with disposable local PostgreSQL/Redis test services. The fixture binds to loopback only, authenticates synthetic senders, accepts only `lead@example.com`, and never relays messages. The test hostname `smtp.127.0.0.1.nip.io` must resolve to `127.0.0.1`; use a local DNS override if necessary.

1. Generate a short-lived TLS certificate and key with DNS SAN `smtp.127.0.0.1.nip.io` outside the repository.
2. Start two processes from [the fixture entry point](server.cjs), passing the private key path, public certificate path, then `tls` or `starttls` (ports 465 and 587 respectively).
3. Start the test runner with `NODE_EXTRA_CA_CERTS` pointing to the fixture certificate and `SMTP_FIXTURE_ENABLED=true`. Load the [API development example](../../../apps/api/.env.example), override the database and Redis URLs with disposable ones, and run [the IMAP reconciliation integration file](../../../apps/api/src/__tests__/integration/imap-reconciliation.test.ts) with one worker and no file parallelism. Only the guarded tests configure and exercise the local SMTP fixture. The separate source canaries use persisted workflow and broadcast pauses to verify containment and source independence. Both transports cover acceptance, concurrent/replayed jobs, 451 retry limits, 550 rejection, held disconnect after DATA and health pauses. For the separate downgrade probe, replace the port 587 process with mode `no-starttls`, unset `SMTP_FIXTURE_ENABLED`, and set `SMTP_DOWNGRADE_FIXTURE_ENABLED=true`.
4. Stop the fixture processes and remove their temporary certificate and key. Do not install the fixture certificate into a system trust store.

This covers local protocol behavior, not live recipient delivery, provider-specific bounce feeds, or production enablement.

## Workflow and broadcast source canaries

Build a local image from the source under test and pass it explicitly to [the canary runner](run-source-canaries.ps1). The runner creates disposable PostgreSQL, Redis, Dovecot and TLS SMTP resources on an internal Docker network and stubs SES. It uses explicit source starts, pauses each scope while the other source proceeds, and resumes only the broadcast selected for the positive control. It also checks queue handoff recovery and that a workflow reply stops the correlated next touch. SMTP acceptance is not proof of delivery.
