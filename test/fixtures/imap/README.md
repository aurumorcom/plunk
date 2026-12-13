# Live IMAP acceptance fixture

This fixture runs the built Plunk connector and queue code against Dovecot over certificate-validated TLS with PostgreSQL and Redis. Use a disposable Docker network, a migrated test database, a test-only Redis database, and an empty mailbox. Do not point the fixture at a real account. No SMTP service is needed.

1. Start an Alpine 3.22 container on the test network with the DNS alias `mailbox.fixture.test`. Mount this directory read-only at `/fixture`, install `dovecot` and `openssl`, and prepare `/srv/mail/Maildir/{cur,new,tmp}` as UID/GID 1000. Generate a short-lived certificate with the DNS SAN `mailbox.fixture.test` and save it as `/tmp/mailbox.crt` with key `/tmp/mailbox.key`. Start Dovecot with `dovecot -F -c /fixture/dovecot.conf`. Do not publish ports on the host.
2. Run a Plunk production image on that network with this directory mounted read-only at `/fixture` and the fixture’s public certificate mounted read-only at `/tmp/mailbox.crt`. Use the API development example for required bootstrap variables, with dummy SES credentials. Override database and Redis URLs to point to the disposable services. Set `NODE_EXTRA_CA_CERTS=/tmp/mailbox.crt`, `EMAIL_ACCOUNT_ALLOWED_MAIL_HOSTS=mailbox.fixture.test`, and a test-only 64-hex-digit `EMAIL_ACCOUNT_ENCRYPTION_KEY`.
3. Override the entrypoint to Node and run `/fixture/live-check.mjs`. The check creates a temporary project and account, verifies startup catch-up and three live IDLE wakeups, forces expiry of a lease held by a separate process, and confirms recovery and stale-generation rejection. It expects five `email.received` events in total and deletes the temporary application data on exit.
4. Remove the disposable mailbox container and its certificate after the run. Recreate the mailbox for subsequent runs so prior messages do not affect the result.

## Wire-level UIDVALIDITY and Redis recovery

From the repository root on Windows with Docker Desktop running in Linux-container mode, build the current workspace and run the disposable drill:

```cmd
docker build --progress=plain -t plunk-local:step9-wire .
powershell -NoProfile -ExecutionPolicy Bypass -File test/fixtures/imap/run-recovery.ps1 -Image plunk-local:step9-wire
```

The [runner](test/fixtures/imap/run-recovery.ps1) migrates fresh PostgreSQL, provisions Dovecot with a fresh trusted TLS certificate, and starts dedicated Redis on an internal Docker network with no published ports. It stops the Redis server (not its container/network endpoint), requires a failed PING, and checks that the restarted server has a different run ID. The runner removes its containers, volumes, network, and temporary files on exit. Use `-LiveCheck` to run the existing startup, IDLE, and lease-takeover regression in separate disposable resources.

The [recovery check](test/fixtures/imap/recovery-check.mjs) deletes and recreates a named Dovecot folder via IMAP, checks the server-reported epoch, and verifies that the checkpoint resets even when the replacement is empty. It checks fencing of an old generation and rejection of a pending old-epoch receipt. A child process pauses after durable discovery, enters the real BullMQ write while Redis is down, and is killed before Redis restarts so a buffered write cannot mask loss. A fresh reconcile must drain the same three receipt IDs, advance the checkpoint, and produce exactly four total inbound emails and four matching events across both epochs. The replacement includes retained mail and a distinct message with the same Message-ID but different parsed content, so neither dropping all low UIDs nor deduplicating on Message-ID alone can pass.

This checks one local mailbox and a Redis restart with an interrupted producer, not stalled-job recovery, database/network partitions, provider compatibility, or production availability. Old-epoch pending receipts remain as historical rows and cannot be applied against the replacement folder.

## Polling without IDLE

Start with a fresh fixture mailbox. Copy [`dovecot.conf`](test/fixtures/imap/dovecot.conf) to a temporary configuration inside the container, then add this protocol block and start Dovecot with that temporary configuration:

```text
protocol imap {
  imap_capability = IMAP4rev1 UIDPLUS
}
```

Run the same image command with `--polling-only` after the script path. The script checks the authenticated server capabilities, verifies the observer releases its lease promptly, and creates a fixture-only scheduler with the application's 60-second cadence. It appends one message after the first empty scan, verifies the next scheduled scan processes it without a manual enqueue, then waits for another scan and asserts one receipt and one inbound event. Allow up to four minutes for the run. Use dedicated test services; the scheduler scans active accounts in its database.

## Initial capacity baseline
+
Use the same TLS setup with IDLE enabled and an empty migrated database and dedicated Redis instance. With per-user paths in [`dovecot.conf`](test/fixtures/imap/dovecot.conf), create and assign ownership of the parent directory `/srv/mail` to UID/GID 1000; Dovecot creates the distinct mailbox directories on demand. Do not publish any ports.
+
Run [`load-check.mjs`](test/fixtures/imap/load-check.mjs) instead of the single-mailbox script, with `EMAIL_ACCOUNT_IMAP_JOBS_ENABLED=true` and `IMAP_CONNECTOR_MAX_SESSIONS=8`. Capture stdout and stderr outside the disposable container; allow up to eight minutes. The fixture starts two independent connector processes and production queue workers, sends three waves to eight mailboxes, abruptly stops one process, sends a burst of three messages per mailbox, and starts a replacement. It asserts 56 unique processed messages and events, no remaining pending receipts, at most 90 seconds per steady or replacement message, at most 180 seconds per recovery message, and graceful shutdown within 35 seconds. It prints per-wave p95 and maximum processing latency, sampled peak queue jobs and pending receipts, and deferred attempts.
+
The [replica wrapper](test/fixtures/imap/replica.mjs) redirects the health port so real connector processes can run in the same disposable container. This baseline does not certify provider compatibility, larger deployments, production DB pool utilization, or production network partitions.
