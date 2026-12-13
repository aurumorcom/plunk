# Technical Implementation Blueprint: Ultra-Lean Team-Based Cold Outreach Engine with Asynchronous Agent Callbacks

## 1. Rule Compliance & Pattern Alignment

### Architectural Standards & Codebase Conventions
- **Ultra-Lean Team Architecture (Zero Redundant Entities)**:
  - Instead of introducing new `Pool`, `PoolUser`, or `Sender` entities, this architecture directly leverages Plunk's existing project team models: **[`model User`](packages/db/prisma/schema.prisma:16)** and **[`model Membership`](packages/db/prisma/schema.prisma:99)**.
  - Team members authenticate through their primary account (`User.email`), matching the sales representative identifier passed from Frappe CRM (`lead_owner`).
  - Project members own or use `EmailAccount` records for verified email sender identities such as `alex.r@tryacme.io`. Future WhatsApp support will use a distinct `WhatsAppAccount` model with its own provider and lifecycle fields.
  - Campaign broadcasts and workflow cold sends select eligible project members and EmailAccounts; campaigns select per recipient send, while workflow cadence and reply-stop behavior remain workflow-specific.
- **CRM Owner and Send-Scope EmailAccount Affinity**:
  - `Contact.userId` with relation `Contact.user` preserves external CRM lead ownership and is project-scoped across workflows/campaigns.
  - EmailAccount assignment is not contact-global. A workflow cold sequence stores its selected account as `WorkflowExecution.emailAccountId` with relation `WorkflowExecution.emailAccount`; each campaign broadcast recipient stores its selected-account snapshot on the existing `Email` row.
  - Workflow cold cadence reuses its run's EmailAccount and maintains email thread headers. A reply stops only the correlated workflow execution unless project-level suppression applies. Campaigns remain broadcasts without workflow cadence or implicit reply-stop behavior.
- **Separation of Concerns**:
  - **Frappe CRM**: Source of truth for lead qualification, contact data, deal stages, and sales representative ownership (`lead_owner: "alex@company.com"`).
  - **n8n / External Agent (Koda / Windmill / LangGraph)**: Autonomous AI brain responsible for deep lead research (Frappe CRM lookups, web scraping, Tavily/Perplexity searches), prompt engineering, and LLM drafting (Claude 3.5 Sonnet / GPT-4o).
  - **Plunk**: Delivery and workflow runtime, asynchronous callback listener, EmailAccount rotation manager, contact-timezone window enforcer, pacing queue, and provider coordinator. This release sends email through AWS SES; WhatsApp support is a future separate account/integration.
- **Koda-Style Asynchronous Protocol (No Polling Sweeps)**:
  - **Outbound Trigger**: Plunk sends an outbound HTTP `POST` to the Agent embedding a standard Koda `webhook` configuration block (`url`, `headers`, `metadata`, `events: ["completed", "failed"]`).
  - **Immediate Acknowledgment**: The Agent immediately returns HTTP `200` or `202 Accepted` with a Job UUID, allowing Plunk's BullMQ worker thread to exit in < 100ms.
  - **Pure Event-Driven Inbound Callback**: When the agent finishes, it issues a `POST` directly to the `webhook.url`:
    - Event Type: `type: "completed"` or `type: "failed"`.
    - Data Envelope: `{ "data": { "subject": string, "body": string, "metadata"?: object } }`.
    - Echoed Metadata: Echoes back `metadata: { stepExecutionId, contactId, senderEmail }`.
  - **No Polling Sweeps**: Pure event-driven execution with an automatic 30-minute timeout safety net.
- **P1 UI Architecture (deferred; P0 is API/runtime only)**:
  - Re-uses exact markup, state management, and component primitives from:
    - [`apps/web/src/components/workflow-steps/WebhookStepDialog.tsx:16`](apps/web/src/components/workflow-steps/WebhookStepDialog.tsx:16) for collapsible payload preview, font-mono URL input, and key-value header builder (`Plus`/`Trash2`).
    - [`apps/web/src/components/workflow-steps/WaitForEventStepDialog.tsx:50`](apps/web/src/components/workflow-steps/WaitForEventStepDialog.tsx:50) for numeric timeout amount and unit selector (`minutes` / `hours`).
  - P1 extends [`apps/web/src/components/TeamSettings.tsx:64`](apps/web/src/components/TeamSettings.tsx:64) to display EmailAccounts; future WhatsApp accounts belong to a distinct settings surface/model.
- **Naming Conventions & Nomenclature**:
  - Prisma models use singular PascalCase names and plural snake_case table mappings. API type modules use lowercase domain filenames. Controllers/services follow existing PascalCase resource/service naming.
  - `EmailAccount` and `Agent` are project-scoped resources. Future WhatsApp support uses a separate `WhatsAppAccount`; do not create a generic channel-account abstraction. Do not add a `SenderPool` model; email rotation selects through project `Membership` and eligible EmailAccounts.
  - Campaigns may hold broadcast sender-selection and JIT configuration only. Cold cadence, contact reply-stop, and sticky workflow execution behavior are implemented by workflow runtime/configuration.
- **Controller & Endpoint Conventions**:
  - P0 mounts project-scoped `@Controller('email-accounts')` -> `/email-accounts`, `@Controller('agents')` -> `/agents`, and `@Controller('callbacks')` -> `/callbacks`, following existing controller conventions.
  - Team member management remains on the existing `/projects/:id/members` route.
  - Uses `@overnightjs/core` decorators (`@Get`, `@Post`, `@Patch`, `@Delete`, `@Middleware([requireAuth, requireEmailVerified])`, `@CatchAsync`).
- **Scale & Query Performance Guidelines**: Complies with [`CLAUDE.md`](CLAUDE.md:10):
  - Compound indexes on `[projectId, status]`, `[projectId, userId]`, `[emailAccountId, status]`, and callback token; do not add a Contact account-affinity index.
  - Avoid N+1 queries: bulk load EmailAccount usage and workflow execution account assignments using existing pipelined Redis patterns.
  - Atomic Redis counters via [`ThrottleService.ts`](apps/api/src/services/ThrottleService.ts:1) or Redis commands (`INCR`, `EXPIRE`).
- **Error Handling**: Uses Plunk's standard HTTP exception hierarchy in [`apps/api/src/exceptions/index.ts`](apps/api/src/exceptions/index.ts:1) with structured machine-readable error codes (`ErrorCode.USER_NOT_FOUND`, `ErrorCode.EMAIL_ACCOUNT_NOT_FOUND`, `ErrorCode.AGENT_NOT_FOUND`, `ErrorCode.CALLBACK_TOKEN_EXPIRED`, `ErrorCode.EMAIL_ACCOUNT_LIMIT_EXCEEDED`, `ErrorCode.INVALID_SCHEDULE_WINDOW`).
- **Logging Standards**: Uses `signale` with subsystem tags (`[TEAM]`, `[MAILBOX]`, `[AGENT]`, `[CALLBACK]`, `[WORKFLOW]`, `[EMAIL-PROCESSOR]`).

---

## 1A. P0 Release Gate: API-First Engine, Safety, Suppression, Replies, and Callback Integrity

P0 delivers a headless/API-operated engine for integrations between Plunk and external services such as Frappe, n8n, or other agents. **P0 includes no dashboard/editor UI changes.** API contracts, authenticated endpoints, runtime behavior, observability through API/logs, and tests are required. P1 adds EmailAccount/Agent setup, workflow authoring/run inspection, and campaign broadcast sender/JIT UI. Require separate staging acceptance and operational go/no-go before production use of each account-backed source. After the dispatch flag removal in Section 12.7, project opt-in and existing readiness checks determine runtime availability; operational approval is not an environment switch. Existing transactional and non-cold email paths retain current behavior unless explicitly routed through the shared eligibility gate.

### P0.1 Recipient eligibility and suppression

- Apply a final, authoritative eligibility check immediately before provider submission on both campaign and workflow send paths; queue-time filtering alone is insufficient because state changes while work is queued.
- Reject when the contact is unsubscribed, permanently bounced, complained, manually suppressed, or the relevant workflow execution is reply-stopped; also reject paused project/campaign/EmailAccount state as applicable. Reuse existing unsubscribe, bounce, complaint, workflow execution, and Email state where reliable.
- Make checks idempotent and return stable API/log reason codes for denied/deferred work. Do not require a new recipient ledger; use existing `Email` and workflow execution/step state where records exist, with structured operational results for pre-send denials.
- Re-read state at the final dispatch boundary so a reply, unsubscribe, or pause recorded after enqueue prevents the provider call. Ensure retries and duplicate jobs cannot bypass the gate.

### P0.2 Inbound replies and cadence stop behavior

- Specify and implement inbound-event transport/provider configuration. SES outbound sending does not itself provide reply ingestion. Correlate inbound message events to project, contact, original sent email/thread, and workflow execution where applicable.
- A confirmed human reply to a workflow cold email marks the correlated `WorkflowExecution` reply-stopped and prevents its future touches. Duplicate provider events must be idempotent. Campaign replies update the existing email/activity state and do not create cadence-stop behavior. Define treatment of automated replies.
- A hard bounce or complaint suppresses future cold outreach. A transient bounce follows a bounded retry policy and must not become permanent suppression solely because it is transient.
- If a reply arrives after a follow-up is queued but before provider submission, the final eligibility check cancels/skips that touch. If it arrives after provider submission starts, record the race and prevent later touches.

### P0.3 Channel-account and EMAIL-domain health/pause controls

- Define health thresholds for EmailAccounts and verified domains using explicit event classes, denominators, measurement windows, and minimum sample sizes. Do not apply email-domain or SES assumptions to future WhatsAppAccount behavior.
- Health-triggered and manual pauses must atomically block new EMAIL capacity reservations and dispatches. Define queued-work handling and persist pause reason/source/time; manual resume is auditable.
- If the workflow execution's assigned EMAIL account pauses mid-cadence, defer for operator action or require an explicit restart/new-thread policy. Never silently switch accounts while claiming thread continuity.

### P0.4 Callback authentication, idempotency, and payload safety

- Treat callback credentials as execution-scoped, opaque, expiring, one-time secrets; store them securely, invalidate them atomically on an accepted terminal event, and redact them from logs, traces, and error responses. Do not rely on a bearer token embedded in the URL as the sole authentication control.
- Authenticate callbacks with a signed request or equivalent secret-header proof. Where signatures are used, validate timestamp and replay window. Resolve the target execution from the server-side credential; never trust callback metadata as authority to choose an execution.
- Persist an event/idempotency identifier and enforce one terminal state transition. Duplicate accepted callbacks receive an idempotent acknowledgment without duplicate sends. Define handling of late and conflicting terminal events.
- Version the callback contract; enforce content type, body-size limits, subject/body constraints, and safe HTML handling using existing project sanitization conventions. Invalid content must not enter the send pipeline.
- Define outbound trigger timeout/retry behavior and a stable idempotency key so trigger retries cannot create duplicate agent jobs. Surface timeout, fallback, and terminal failure outcomes in execution state and operator-visible diagnostics.

### P0.5 API-level controls, delivery history, and operability

- Provide authenticated API controls for project, EmailAccount, and workflow execution pause/cancel/resume, plus campaign pause/cancel where broadcast sender/JIT features are enabled. Controls must block new work and queued jobs; define retain/cancel/defer semantics.
- Use existing workflow execution/step and `Email` records for delivery history. Audit manual/automated pause/resume, suppression changes, sender reassignment, and cancellation without introducing a campaign recipient ledger. P0 integrations inspect status through API endpoints and structured logs; dashboard is not a dependency.

### P0 dispatch invariant

A workflow cold-outreach message may be submitted only when its workflow execution is active, contact eligibility passes at the final dispatch boundary, project and selected EmailAccount are unpaused, capacity is reserved, and any agent-generated content passed callback/content validation. A broadcast campaign send follows campaign state and contact eligibility plus project/campaign/EmailAccount pause state. Denials return stable API/log reason codes; retries and replays cannot bypass these guards. Enforce all invariants in API/runtime without UI.

## 2. Complete File & Directory Structure

### Naming and responsibility conventions verified in this repository

- API resource controllers use PascalCase plural filenames in `apps/api/src/controllers/` (for example [`Campaigns.ts`](apps/api/src/controllers/Campaigns.ts:1), [`Webhooks.ts`](apps/api/src/controllers/Webhooks.ts:1)); API services use PascalCase `*Service.ts` (for example [`EmailService.ts`](apps/api/src/services/EmailService.ts:1)); shared queue processors and worker entrypoints use lowercase kebab-case `*-processor.ts` / `worker.ts` in `apps/api/src/jobs/` (for example [`email-processor.ts`](apps/api/src/jobs/email-processor.ts:1), [`worker.ts`](apps/api/src/jobs/worker.ts:1)).
- Tests are colocated by subsystem under `controllers/__tests__`, `services/__tests__`, `jobs/__tests__`; broad API integration tests live under `apps/api/src/__tests__/integration`. Follow those locations rather than inventing a `jobs/unit` or generic `apps/api/src/__tests__/unit` hierarchy.
- API type modules use lowercase domain names in `packages/types/src/api/`, and exports are registered through [`api/index.ts`](packages/types/src/api/index.ts:1) and the package barrel [`src/index.ts`](packages/types/src/index.ts:1). A single `email-account.ts` is the domain contract; do not split protocol DTOs into arbitrary `callback.ts`/`template.ts` files unless those are distinct existing API domains.
- Responsibility boundaries: controllers validate/authenticate and call services; services own domain operations; queue processor files are thin BullMQ adapters around service operations; the dedicated IMAP connector owns socket lifecycle and discovery only. MIME parsing/correlation/state transitions belong in the inbound domain service, not in `Webhooks.ts`, the listener loop, or a monolithic queue processor.

```text
plunk/
├── packages/
│   ├── db/
│   │   └── prisma/
│   │       ├── schema.prisma (M)
│   │       └── migrations/
│   │           └── <generated_timestamp>_cold_email_email_accounts_agents_smtp_imap/ (+ migration.sql)
│   ├── shared/
│   │   └── src/schemas/index.ts (M)
│   └── types/
│       └── src/api/
│           ├── email-account.ts (+)
│           ├── campaign.ts (M)
│           ├── contact.ts (M)
│           ├── user.ts (M)
│           └── index.ts (M: export email-account contract)
├── apps/
│   ├── api/
│   │   ├── package.json (M: reviewed SMTP/IMAP client dependencies)
│   │   └── src/
│   │       ├── app.ts (M: mount controllers / schedule repeatable reconciliation)
│   │       ├── controllers/
│   │       │   ├── Agents.ts (+)
│   │       │   ├── Callbacks.ts (+)
│   │       │   ├── Campaigns.ts (M)
│   │       │   ├── Contacts.ts (M)
│   │       │   ├── EmailAccounts.ts (+)
│   │       │   ├── Templates.ts (M)
│   │       │   ├── Users.ts (M)
│   │       │   └── Webhooks.ts (M only for legacy SES behavior, not IMAP ingestion)
│   │       ├── exceptions/index.ts (M)
│   │       ├── services/
│   │       │   ├── AgentService.ts (+)
│   │       │   ├── CampaignService.ts (M)
│   │       │   ├── EmailAccountService.ts (M: CRUD, credentials, readiness, selection, IMAP sync/leases/checkpoints/discovery)
│   │       │   ├── EmailHeaderService.ts (M)
│   │       │   ├── EmailService.ts (M: existing send orchestration plus SMTP dispatch, inbound processing/correlation, delivery state)
│   │       │   ├── keys.ts (M only if Redis lock/queue keys are needed)
│   │       │   ├── QueueService.ts (M: queue declarations and enqueue helpers)
│   │       │   ├── SESService.ts (M only to preserve explicit legacy SES route)
│   │       │   └── WorkflowExecutionService.ts (M: stop correlated run atomically)
│   │       ├── jobs/
│   │       │   ├── campaign-processor.ts (M)
│   │       │   ├── email-processor.ts (M: shared gates then SMTP or legacy SES adapter)
│   │       │   ├── inbound-email-processor.ts (+: bounded receipt processing)
│   │       │   ├── imap-reconcile-processor.ts (+: short bounded reconciliation job)
│   │       │   ├── imap-listener.ts (+: dedicated process entrypoint; no BullMQ job held for IDLE)
│   │       │   ├── scheduled-processor.ts (M)
│   │       │   └── worker.ts (M: register BullMQ processors, not persistent IMAP sessions)
│   │       ├── controllers/__tests__/
│   │       │   └── EmailAccounts.test.ts (+)
│   │       ├── services/__tests__/
│   │       │   ├── EmailAccountService.test.ts (+)
│   │       │   └── EmailService.test.ts (M)
│   │       ├── jobs/__tests__/
│   │       │   ├── email-processor.test.ts (M)
│   │       │   ├── imap-reconcile-processor.test.ts (+)
│   │       │   ├── inbound-email-processor.test.ts (+)
│   │       │   └── imap-listener.test.ts (+: lifecycle/protocol behavior via fakes)
│   │       └── __tests__/integration/
│   │       ├── agent-callbacks.test.ts (+)
│   │       ├── campaign-sender-rotation.test.ts (+)
│   │       ├── email-account-smtp.test.ts (+)
│   │       ├── imap-ingestion.test.ts (+)
│   │       ├── inbound-reply-stop.test.ts (+)
│   │       └── workflow-cold-email.test.ts (+)
│   ├── web/ (P1 only; excluded from P0)
│   │   └── P1 UI changes are detailed in Section 9.4 and are not P0 deliverables.
│   └── wiki/ (M: SMTP/IMAP setup and legacy SES boundary)
│       └── content/docs/self-hosting/email-setup.mdx
└── docker-compose.yml (M: separate connector process/service and health configuration)
```

Follow existing domain-service consolidation: keep Email transport and inbound message lifecycle in the existing `EmailService.ts`, and EmailAccount configuration, credential protection, connection tests, IMAP synchronization, lease/checkpoint lifecycle, and discovery in the existing `EmailAccountService.ts`. These files already exist, so mark them modified and extend their domain responsibilities rather than creating parallel services. Do not add separate transport, inbound, sync, lease, discovery, or secret services unless a concrete independent lifecycle later warrants an approved refactor. `jobs/imap-listener.ts` owns only long-running socket lifecycle and delegates account synchronization to `EmailAccountService`; BullMQ processors remain thin adapters. Recurring reconciliation scheduling belongs beside existing repeatable-job setup in `app.ts`, so no separate scheduler file is proposed. Keep tests colocated in existing `services/__tests__`, `jobs/__tests__`, `controllers/__tests__`, and cross-service `apps/api/src/__tests__/integration`. The API type change is `email-account.ts` and its barrel; campaign/contact/user modules are modified only where their public contracts actually change. Keep generated migration timestamp abstract. Dependency addition is conditional on review because the API currently includes `mailparser` but no identified IMAP or SMTP client library ([`package.json`](apps/api/package.json:17)).

---

## 3. System-Wide Impact Analysis & Separation of Concerns

### Contact CRM Affinity, Workflow Lifecycle, and Broadcast Selection

```mermaid
erDiagram
    Project ||--o{ Membership : has
    User ||--o{ Membership : participates_as_team_member
    Project ||--o{ Agent : owns
    Domain ||--o{ EmailAccount : verifies
    
    User ||--o{ EmailAccount : owns_email_identity
    Project ||--o{ EmailAccount : scopes_email_identity
    
    User ||--o{ Contact : crm_assigned_persona
    WorkflowExecution }o--|| EmailAccount : sticky_sender_for_run
    EmailAccount ||--o{ Email : used_to_send
    
    Agent ||--o{ WorkflowStep : jit_copy_for_workflow
    Agent ||--o{ Campaign : jit_copy_for_broadcast
    Workflow ||--o{ WorkflowExecution : has_contact_runs
    Contact ||--o{ WorkflowExecution : enters_workflow
```

### Cross-System Architecture Matrix

```text
+-----------------------+----------------------------------+----------------------------------+----------------------------------+
| DOMAIN / CONCERN      | FRAPPE CRM                       | n8n / KODA / EXTERNAL AGENT      | PLUNK EMAIL PLATFORM             |
+-----------------------+----------------------------------+----------------------------------+----------------------------------+
| Primary Role          | CRM Database & Lead Pipeline     | AI Brain & Research Orchestrator | Delivery Mesh & Queue Pacer      |
| Lead State & Lifecycle| Lead stage (Open, Cold, Replied) | Temporary pipeline execution     | Contact record (email, metadata) |
| Sales Rep Assignment  | lead_owner (alex@company.com)    | Resolves rep persona & tone      | Maps lead_owner to User.email    |
| Research & Intel      | Custom fields, notes, deal score | Web scraping, Perplexity, Tavily | Zero research responsibilities   |
| Copywriting & Prompts | None                             | Claude 3.5 Sonnet prompt chains  | Evaluates JIT subject & body     |
| Protocol Handling     | None                             | Koda Webhook Object & Lifecycle  | Event-driven callback receiver   |
| Sender Infrastructure | None                             | None                             | Email accounts, verified domains, SES limits |
| Sender Rotation       | None                             | None                             | Membership and EmailAccount selection |
| Sending Rate / Pacing | None                             | None                             | Configured EMAIL limits and workflow pacing |
| Audience Timezone     | Captures prospect timezone/city  | None                             | Enforces 09:00-17:00 M-F window  |
| Deliverability Safety | None                             | None                             | 1-to-1 RFC headers, auto-pause   |
+-----------------------+----------------------------------+----------------------------------+----------------------------------+
```

---

## 4. File-by-File Logical Blueprint

### A. Data Layer (`packages/db`)

#### 1. [`packages/db/prisma/schema.prisma`](packages/db/prisma/schema.prisma:1)
- **Model Specifications**:
  - **`enum TemplateType` Update**: Add `COLD` to [`enum TemplateType`](packages/db/prisma/schema.prisma:322).
  - **`enum EmailAccountStatus`**: Values `ACTIVE`, `PAUSED`, `REQUIRES_SETUP`, `ERROR`; omit `WARMING` until an actual warm-up lifecycle is implemented.
  - Future WhatsApp support adds a distinct `WhatsAppAccount` model with its own status and provider contract; no generic cross-channel account model or `ChannelType` is introduced in this scope.
  - **`enum AgentType`**: Values `WEBHOOK` (external n8n/Koda agent), `DIRECT` (direct LLM provider).
  - **Updates to `model User`** ([`schema.prisma:16`](packages/db/prisma/schema.prisma:16)):
    - Do not add persona/profile metadata fields to User. User remains the authentication/account identity.
    - Relations only: `emailAccounts EmailAccount[]` and `contacts Contact[]` as CRM-assigned owner, subject to the existing relation shape and project-scoped membership validation.
  - **Sender presentation data**:
    - Store sender-specific presentation fields on `EmailAccount` (for example `fromName`, signature, role/title, and optional scheduling URL) only if they are required by the approved outbound payload. These values describe the selected sending identity, not the Plunk login user.
    - Agent trigger persona is resolved from the selected EmailAccount and its owning User's existing email identifier; do not read `User.name`, `User.role`, `User.signature`, or `User.calendlyUrl`.
  - **Updates to `model Membership`** ([`schema.prisma:99`](packages/db/prisma/schema.prisma:99)):
    - Do not add an `isSender` field; sender eligibility is implicit in having an active project Membership and at least one eligible EmailAccount.
    - Add `weight Int @default(1)` only if weighted rotation is retained; otherwise use the existing uniform rotation and do not add a weight field.
  - **`model EmailAccount`** (`@@map("email_accounts")`):
    - `id`: String UUID `@id @default(uuid())`.
    - `from`: normalized verified sender email address.
    - `fromName`: optional sender display name; `replyTo`: optional email reply-to address.
    - `provider`: email transport/provider preset identifier; SMTP/IMAP endpoints and auth configuration are specified by the authoritative Section 11 transport contract. Legacy SES paths remain separate.
    - `dailyLimit`: optional email sending limit.
    - `status`: `EmailAccountStatus`; `statusReason` records readiness/pause reason.
    - `userId`, `projectId`, and `domainId`; owner must have project Membership and the verified Domain must belong to that project.
    - Relations to project, owner User, verified Domain, workflow executions, and sent Emails. No Contact relation and no campaign-recipient relation.
    - Constraints: unique `[projectId, from]`; indexes `[projectId, status]`, `[userId, status]`, `[domainId]`.
    - Future `WhatsAppAccount` is a separate, out-of-scope model with WhatsApp-specific identity, credentials reference, limits, status, and lifecycle.
  - **`model Agent`** (`@@map("agents")`):
    - `id`: String UUID `@id @default(uuid())`.
    - `name`: String (e.g. "n8n Cold Outreach Researcher").
    - `description`: String?.
    - `type`: AgentType `@default(WEBHOOK)`.
    - `url`: String (the external webhook trigger URL).
    - `headers`: Json? (custom headers array/map).
    - `timeoutSeconds`: Int `@default(1800)` (30 minutes timeout for callback return).
    - `fallbackTemplate`: Relation to `Template? @relation(fields: [fallbackTemplateId], references: [id], onDelete: SetNull)`.
    - `fallbackTemplateId`: String?.
    - `project`: Relation to `Project(id)` on delete cascade.
    - `projectId`: String.
    - `workflowSteps`: Relation to `WorkflowStep[]`.
    - `campaigns`: Relation to `Campaign[]`.
    - `createdAt`, `updatedAt`: DateTime.
    - Attributes: `@@index([projectId])`, `@@map("agents")`.
  - **Updates to `model WorkflowStep`**:
    - Add `agent`: Relation to `Agent? @relation(fields: [agentId], references: [id], onDelete: SetNull)`.
    - Add `agentId`: `String?`.
    - Attributes: Add `@@index([agentId])`.
  - **Updates to `model WorkflowStepExecution`**:
    - Add `callbackToken`: `String? @unique`.
    - Add `callbackTimeoutAt`: `DateTime?`.
    - Attributes: Add `@@index([callbackToken])`, Add `@@index([status, callbackTimeoutAt])`.
  - **Updates to `model Template`**:
    - Do not add sender-rotation or Agent lifecycle fields to reusable templates. Template remains reusable content; workflow step and campaign broadcast configuration select template versus JIT Agent independently.
  - **Updates to `model Campaign`**:
    - Preserve broadcast lifecycle and fields. Add optional sender-selection policy over eligible project Memberships/EmailAccounts and optional campaign-level `agentId` for JIT copy generation.
    - Do not add cadence, sticky workflow-run affinity, or reply-stop fields. Do not add a campaign recipient ledger.
    - Campaign sender and generation configuration are project-scoped and validated against campaign `projectId`.
  - **Updates to `model Contact`**:
    - Add nullable `userId String?` and `user User?` relation for the CRM-assigned Plunk user identity.
    - Do not add an EmailAccount or WhatsAppAccount foreign key on Contact; EmailAccount selection is scoped to workflow execution or campaign Email.
    - Validate `userId` has Membership in the Contact's project. Each Email snapshots actual sender identity so later CRM reassignment does not alter historical sends.
    - Add compound index `[projectId, userId]`.
  - **Updates to `model WorkflowExecution`**:
    - Add nullable `emailAccountId String?` and `emailAccount EmailAccount?` relation, sticky across cold-email steps within this workflow run.
    - Validate the EmailAccount belongs to the workflow/contact project and is owned by the Contact's CRM-assigned user where applicable.
    - Add index `[emailAccountId, status]`; workflow run owns this account affinity, not Contact.
  - **Updates to `model Email`**:
    - `emailAccountId`: `String?`.
    - `emailAccount`: Relation to `EmailAccount? @relation(fields: [emailAccountId], references: [id], onDelete: SetNull)`.
    - `agentId`: `String?`.
    - `agent`: Relation to `Agent? @relation(fields: [agentId], references: [id], onDelete: SetNull)`.
    - Attributes: Add `@@index([emailAccountId, sentAt])`, Add `@@index([agentId])`.

---

### B. Shared Contracts & Types Layer

#### 2. [`packages/shared/src/schemas/index.ts`](packages/shared/src/schemas/index.ts:1)
- **Exports**:
  - `MembershipSchemas.updateMember` (Modified):
    - Do not add an `isSender` field; active Membership is the implicit team eligibility boundary for sender selection.
    - Add `weight`: `z.number().int().min(1).max(10).optional()` only if weighted rotation remains an approved selection policy.
  - `EmailAccountSchemas` includes optional sender-presentation fields only when retained on EmailAccount; do not define a User persona update schema or User persona endpoint.
  - `EmailAccountSchemas`:
    - `create`: accepts `from`, optional `fromName` and `replyTo`, verified `domainId`, owner `userId`, and optional `dailyLimit`.
    - `update`: accepts mutable sender fields, limit, and status; changing project/owner/domain requires project-scoped validation.
    - Validate Membership, User, and Domain against authenticated project context. Future WhatsApp uses its separate schema/model.
  - `AgentSchemas`:
    - `create`: `z.object({ name: z.string().min(1).max(100), description: z.string().max(500).optional(), url: z.string().url(), headers: z.record(z.string()).optional(), timeoutSeconds: z.number().int().min(60).max(7200).default(1800), fallbackTemplateId: uuid.optional() })`.
    - `update`: `z.object({ name: z.string().min(1).max(100).optional(), description: z.string().max(500).optional(), url: z.string().url().optional(), headers: z.record(z.string()).optional(), timeoutSeconds: z.number().int().min(60).max(7200).optional(), fallbackTemplateId: uuid.optional().nullable() })`.
  - `CallbackSchemas`:
    - `agentReturn`: `z.object({ success: z.boolean(), type: z.enum(['completed', 'failed', 'cancelled']), id: z.string().optional(), webhookId: z.string().optional(), data: z.object({ subject: z.string().min(1).optional(), body: z.string().min(1).optional(), metadata: z.record(z.unknown()).optional() }).optional(), error: z.string().nullable().optional(), metadata: z.record(z.unknown()).optional() }).refine(d => !d.success || (d.type === 'completed' && !!d.data?.subject && !!d.data?.body), { message: 'subject and body are required when type is completed' })`.
  - `ContactSchemas.create` & `ContactSchemas.update` (Modified):
    - Add `user`: `z.string().email().optional()` for the external CRM owner email; resolve it to project `User.id` and persist in `Contact.userId`/`Contact.user`.
  - `WorkflowStepConfigSchemas.sendEmail` (Modified):
    - Use a versioned, discriminated JSON config with `content.mode` (`TEMPLATE`/`AGENT`), `sender.mode` (`FIXED`/`ROTATE`), eligible Membership/EmailAccount constraints, and cold delivery settings. Keep legacy configs parseable and behavior unchanged.
    - Validate all template, Agent, Membership, User, EmailAccount, and Domain references against the owning workflow project at save time and execution time.
    - Refinement: require exactly one valid content source and a valid sender policy; runtime final eligibility is mandatory and cannot be disabled by config.

#### 3. API contract modules

- [`packages/types/src/api/email-account.ts`](packages/types/src/api/email-account.ts:1): `CreateEmailAccountData`, `UpdateEmailAccountData`, and focused `EmailAccountResponse`/`EmailAccountListItem` projections where response shape differs from Prisma.
- [`packages/types/src/api/agent.ts`](packages/types/src/api/agent.ts:1): `CreateAgentData`, `UpdateAgentData`, and `AgentResponse` with secret fields excluded.
- [`packages/types/src/api/callback.ts`](packages/types/src/api/callback.ts:1): `AgentCallbackPayload` with explicit contract version and idempotency/event identity.
- Keep request/response types in lowercase singular domain files under `packages/types/src/api/`; Zod runtime validators remain in `packages/shared/src/schemas/index.ts` following existing conventions. Avoid generic `DTO` suffixes unless projection semantics require it.

---

### C. Services & Core Backend (`apps/api`)

#### 4. [`apps/api/src/app.ts`](apps/api/src/app.ts:153)
- **Mounting Controllers**:
  ```typescript
  this.addControllers([
    new Actions(),
    new Activity(),
    new Analytics(),
    new Auth(),
    new Campaigns(),
    new Oauth(),
    new Users(),
    new Contacts(),
    new Domains(),
    new Emails(),
    new Projects(),
    new Segments(),
    new Templates(),
    new Unsubscribe(),
    new Uploads(),
    new Webhooks(),
    new Workflows(),
    new Events(),
    new Config(),
    new EmailAccounts(),  // Route: /email-accounts
    new Agents(),     // Route: /agents
    new Callbacks(),  // Route: /callbacks
  ]);
  ```

#### 5. [`apps/api/src/services/keys.ts`](apps/api/src/services/keys.ts:1)
- **Additions**:
  ```typescript
  Team: {
    roundRobinIndex(projectId: string): string {
      return `team:rr:${projectId}`;
    },
  },
  EmailAccount: {
    dailyUsage(emailAccountId: string, date: string): string {
      return `email-account:usage:${emailAccountId}:${date}`;
    },
    lastScheduled(emailAccountId: string): string {
      return `email-account:last_scheduled:${emailAccountId}`;
    },
    bounceCount(emailAccountId: string): string {
      return `email-account:bounces:${emailAccountId}`;
    },
    complaintCount(emailAccountId: string): string {
      return `email-account:complaints:${emailAccountId}`;
    },
  },
  ```

#### 6. [`apps/api/src/exceptions/index.ts`](apps/api/src/exceptions/index.ts:5)
- **Additions to `ErrorCode`**:
  - `USER_NOT_FOUND = 'USER_NOT_FOUND'`
  - `EMAIL_ACCOUNT_NOT_FOUND = 'EMAIL_ACCOUNT_NOT_FOUND'`
  - `AGENT_NOT_FOUND = 'AGENT_NOT_FOUND'`
  - `CALLBACK_TOKEN_EXPIRED = 'CALLBACK_TOKEN_EXPIRED'`
  - `EMAIL_ACCOUNT_LIMIT_EXCEEDED = 'EMAIL_ACCOUNT_LIMIT_EXCEEDED'`
  - `INVALID_SCHEDULE_WINDOW = 'INVALID_SCHEDULE_WINDOW'`

#### 7. [`apps/api/src/services/EmailAccountService.ts`](apps/api/src/services/EmailAccountService.ts:1)
- **Purpose**: Project-scoped EmailAccount CRUD and sender resolution, SMTP/IMAP credential protection and connection tests, readiness, IMAP account/folder synchronization, leases/fencing, UID checkpoints, and receipt discovery. Keep all EmailAccount-scoped lifecycle together; no separate sync, lease, discovery, or secret service. No persisted sender-pool entity.
- **Dependencies**: Prisma, secret-encryption provider, reviewed SMTP/IMAP protocol clients, BullMQ queue helpers, and existing Redis/throttle primitives as needed. Scheduling remains in workflow runtime unless a separately reusable scheduling contract is proven.
- **Public Methods**:
  - `resolveEmailAccount(projectId: string, contact: Contact, source: 'WORKFLOW' | 'CAMPAIGN', selectionConfig: EmailSenderSelectionConfig)`:
    - *Step-by-Step Logic*:
      1. Query active team members for this project through `Membership`, including their `user` and eligible `EmailAccount` records. Sender eligibility is implicit: a member participates only when they have at least one active, verified, healthy EmailAccount; do not read or persist an `isSender` flag.
      2. **Tier 1 Resolution (Team Member Persona)**:
         - If `contact.userId` is set, verify the related User has Membership in this project and honor that CRM owner identity.
         - If no CRM owner is assigned, resolve an eligible User through project Membership and eligible EmailAccounts; persist the selected user to `Contact.userId` atomically.
      3. **EmailAccount resolution by send scope**:
         - Workflow cold email: if `execution.emailAccountId` is set, verify the related EmailAccount belongs to this project and resolved User and is ready; reuse it for follow-up thread continuity.
         - If no workflow account is assigned, choose an eligible EmailAccount for the selected User using the configured capacity-aware policy and atomically persist `WorkflowExecution.emailAccountId`.
         - Campaign broadcast: choose an eligible EmailAccount per recipient send and store the actual account/persona snapshot on the existing `Email` row. Do not create or update a campaign-recipient ledger.
      4. **Schedule & Quota Enforcement**:
         - Calculate the workflow cold-send slot in the contact's timezone through workflow scheduling logic and the configured send window.
         - For EMAIL accounts, check daily usage against the account's EMAIL-specific configured limit.
         - If capacity is available: reserve through the chosen existing atomic queue/Redis mechanism and return `{ user, emailAccount, scheduledDate, delayMs }`.
         - If EMAIL capacity is exhausted: defer to the next eligible contact-local send window and return an inspectable reason; do not count deferred capacity as a completed send.

#### 8. [`apps/api/src/services/EmailService.ts`](apps/api/src/services/EmailService.ts:1)
- **Purpose**: Extend the existing Email domain service; do not create parallel transport or inbound services. Own outbound message lifecycle, SMTP dispatch for EmailAccount-backed cold sends, inbound message parsing/persistence/correlation, and delivery outcome semantics while preserving existing SES-backed paths.
- **Dependencies**: Prisma, existing MIME/header and sanitization utilities, `EmailAccountService` for secret-safe account transport/config and receipt discovery, `WorkflowExecutionService` for atomic stop-on-reply transitions, BullMQ queue services, and the existing `SESService` for legacy sends.
- **Public responsibilities and logic**:
  1. Preserve existing `EmailService` orchestration and record creation behavior for unaffected transactional/legacy sends.
  2. For EmailAccount cold sends, apply existing final eligibility/idempotency gates, obtain safe transport configuration via `EmailAccountService`, create stable RFC Message-ID/thread headers, perform authenticated SMTP submission, and persist accepted, rejected, or ambiguous outcomes without conflating SMTP acceptance with delivery.
  3. For inbound receipt jobs, parse bounded MIME, sanitize HTML, retain relevant headers, deduplicate against the durable receipt, create the inbound Email/activity idempotently, correlate `In-Reply-To`/`References` within project and EmailAccount, classify auto-replies, and invoke the workflow execution transition only for a correlated human reply.
  4. Keep inbound contact subscription state unchanged; unmatched messages remain inspectable inbound activity and do not stop an unrelated run.
- **Edge cases**: SMTP ambiguous acceptance must not trigger blind duplicate send; repeated inbound processing must not duplicate Email/Event/stop effects; malformed or oversized MIME is quarantined; missing or foreign thread identifiers do not correlate; legacy SES regression paths remain unchanged.

#### 9. [`apps/api/src/services/ContactService.ts`](apps/api/src/services/ContactService.ts:362)
- **Modifications to [`create()`](apps/api/src/services/ContactService.ts:202) and [`upsert()`](apps/api/src/services/ContactService.ts:362)**:
  - When `data.user` (Frappe CRM lead owner email) is passed:
    - Query `User` where `email = data.user` and user has `Membership` in this project.
    - If found: connect `Contact.user` / persist `Contact.userId = user.id`.

#### 9. [`apps/api/src/services/AgentService.ts`](apps/api/src/services/AgentService.ts:1)
- **Modifications to Outbound Trigger**:
  - Dispatches Koda-style trigger payload with the selected EmailAccount sender profile and owner identity; never includes invented User persona fields:
    ```json
    {
      "contact": { "id": "...", "email": "..." },
      "sender": {
        "name": emailAccount.fromName || emailAccount.from.split('@')[0],
        "email": emailAccount.from,
        "ownerEmail": owner.email,
        "role": emailAccount.role,
        "signature": emailAccount.signature,
        "calendlyUrl": emailAccount.calendlyUrl
      },
      "emailAccount": {
        "emailAccountId": "...",
        "from": emailAccount.from,
        "fromName": emailAccount.fromName,
        "replyTo": emailAccount.replyTo
      },
      "webhook": {
        "url": "{configured public API base URL}/callbacks/agents",
        "headers": { "Authorization": "Bearer TOKEN" },
        "metadata": { "stepExecutionId": "...", "contactId": "..." },
        "events": ["completed", "failed"]
      }
    }
    ```

#### 10. [`apps/api/src/controllers/Callbacks.ts`](apps/api/src/controllers/Callbacks.ts:1)
- **Controller contract:** Accept JSON at POST /callbacks/agents, enforce the 256 KiB raw body limit, read the execution credential from the Authorization header, and verify timestamped proof against the exact request bytes before validating the payload. Resolve the execution server-side. Acknowledge valid terminal callbacks without claiming that continuation has happened.

#### 11. [`apps/api/src/controllers/EmailAccounts.ts`](apps/api/src/controllers/EmailAccounts.ts:1), [`Agents.ts`](apps/api/src/controllers/Agents.ts:1), and callback controller
- **Endpoints**:
  - `POST /email-accounts`, `GET /email-accounts`, `GET /email-accounts/:id`, `PATCH /email-accounts/:id`, `DELETE /email-accounts/:id`
  - `POST /agents`, `GET /agents`, `GET /agents/:id`, `PATCH /agents/:id`, `DELETE /agents/:id`
  - Do not add `PATCH /users/@me/persona`; sender presentation is configured through the project-scoped EmailAccount contract if those fields are retained.

---

### D. P1 Frontend Dashboard (`apps/web`) — excluded from P0

#### 12. [`apps/web/src/components/TeamSettings.tsx`](apps/web/src/components/TeamSettings.tsx:64)
- **Enhancement**:
  - Extends existing Team member rows with an **Email accounts** drawer/modal:
    - Lists the member's EmailAccounts (e.g. `alex.r@tryacme.io`).
    - Shows email-specific daily limit, sends/reservations, readiness, and verified domain.
    - Button to `"Add Email account"`.
    - Do not add a sender-participation checkbox. A team member appears in rotation when they have an active project Membership and an eligible EmailAccount; the UI shows account readiness and rotation eligibility derived from those records.

#### 13. [`apps/web/src/components/agents/AgentModal.tsx`](apps/web/src/components/agents/AgentModal.tsx:1)
- **Direct Code Reuse from [`WebhookStepDialog.tsx`](apps/web/src/components/workflow-steps/WebhookStepDialog.tsx:1) & [`WaitForEventStepDialog.tsx`](apps/web/src/components/workflow-steps/WaitForEventStepDialog.tsx:1)**:
  - Header: Dialog Title "Configure Research & Copywriting Agent".
  - Subtitle: "Connect an external AI engine or scraping workflow to draft custom email copy."
  - Field 1: **Agent Name** (`Input`).
  - Field 2: **Endpoint URL** (Font-mono `Input` with placeholder `https://windmill.company.com/api/w/.../scrape`).
  - Field 3: **Dispatched Webhook Payload Preview**: Reuses `<Collapsible>` from `WebhookStepDialog.tsx:73` displaying the JSON schema Plunk sends to the agent including the Koda `webhook` block.
  - Field 4: **Outbound Request Headers**: Reuses the dynamic header key-value rows from `WebhookStepDialog.tsx:145` with `Plus` and `Trash2` buttons.
  - Field 5: **Callback Timeout**: Reuses the amount and unit selector from `WaitForEventStepDialog.tsx:50` (numeric input + Select unit: `minutes` / `hours`).
  - Field 6: **Fallback Template**: Select dropdown populated with project templates to use if the agent times out or fails.

---

## 5. Refactoring Plan

### Summary of System Transitions

```text
+-----------------------------------------------------------------------------------------------------------------------+
| SUBSYSTEM              | PREVIOUS DESIGN                          | ULTRA-LEAN TEAM TARGET ARCHITECTURE               |
+-----------------------------------------------------------------------------------------------------------------------+
| Sending Team Entity    | Redundant "Pool" & "PoolUser" models     | Re-uses Plunk's existing Team (Membership) models.|
| Sender Representation  | Redundant "Sender" entity                | User is the owner/CRM identity; sender presentation belongs to EmailAccount. |
| Sender Identity        | One configured from-address per send      | Project-scoped EmailAccount records.              |
| Sticky Affinity        | No run-scoped email-account affinity       | CRM owner on Contact; sticky EmailAccount on WorkflowExecution. |
| Multi-User Rotation    | Unimplemented in a single workflow       | Project Membership and eligible EmailAccounts are rotated. |
| AI & Research Engine   | Embedded in Plunk or sync webhook        | Asynchronous external Agent (n8n / Koda / API).   |
| Webhook Handling       | Synchronous HTTP blocking worker thread  | Async trigger (200/202) + Koda-style callback.    |
| Callback Endpoint      | Custom unmounted path                    | Fixed callback route with header-only credential. |
| UI Modal Paradigm      | Generic dialog                           | Clones WebhookStepDialog & WaitForEventStepDialog.|
| Frappe CRM Integration | Tight coupling inside Plunk              | Frappe pushes lead_owner -> User.email            |
| Pacing & Windows       | Burst sends 24/7 at SES speed            | 6-12 min jitter delay; contact 09:00-17:00 window.|
| Deliverability Headers | Injects bulk headers & HTML opt-out table| Conversational 1-to-1 headers & layout.           |
+-----------------------------------------------------------------------------------------------------------------------+
```

---

## 6. Comprehensive Testing Plan (MANDATORY)

### P0 Release-Gate Tests

#### Unit tests

- **Eligibility and suppression:** independently verify that unsubscribe, permanent bounce, complaint, human reply, manual suppression, inactive workflow execution, paused campaign/project/EmailAccount, and missing or invalid capacity reservation each block dispatch with the expected stable reason. Eligible state permits only one dispatch claim.
- **Enqueue-to-dispatch races:** re-read eligibility after queue delay; a reply, unsubscribe, or pause recorded before provider submission prevents the provider call. Concurrent and duplicate workers cannot both claim the same outreach touch.
- **Inbound events:** duplicate events do not duplicate transitions; human reply stops future touches; automated replies follow the documented policy; hard and transient bounces follow distinct suppression/retry paths.
- **EmailAccount health:** threshold evaluation respects rate denominator, measurement window, and minimum sample size; automated pause blocks new reservations and dispatch; resume creates an audit event; a paused sticky account defers or follows an explicit restart/new-thread policy without silent reassignment.
- **Callback security/lifecycle:** invalid signature or token, expired token, replay, wrong execution, malformed/oversized payload, invalid generated content, duplicate callback, conflicting/late terminal callback, timeout, and trigger retry are tested. A duplicate callback or trigger cannot create a second send.
- **Kill switches and audit:** campaign/project/EmailAccount pause blocks queued and new work; resume follows the documented retain/cancel/defer policy; each decision has a durable reason and audit entry.

#### Integration tests

- Exercise campaign and workflow send paths through the same final eligibility gate against persisted unsubscribe, bounce, complaint, reply, suppression, workflow execution, campaign, project, and EmailAccount state.
- Deliver an inbound reply after follow-up enqueue but before processor dispatch; assert no provider call, no later cadence touch, and a durable skip reason.
- Replay callback and outbound trigger requests across API/queue persistence; assert one terminal execution transition and at most one email send.
- Pause an EmailAccount or campaign during queue wait and after reservation; assert dispatch is blocked and reservations are released or reconciled according to the defined policy.
- Simulate provider timeout and duplicate queue delivery; assert provider attempt state, retry policy, quota accounting, and dispatch audit remain consistent.

#### Release criteria

- All P0 unit and integration tests pass.
- No cold-outreach route can bypass final eligibility, pause checks, callback/content validation, or dispatch-decision recording.
- Existing transactional delivery regression tests pass unchanged unless a shared behavior change is explicitly documented.

### A. Unit Tests

#### Target File: `apps/api/src/services/__tests__/EmailAccountService.test.ts`
1. **Contact-Level CRM Affinity Retention**:
   - *Test*: A contact assigned to a project member retains that CRM persona across workflow cold sends; each workflow execution stores its own EmailAccount affinity, and changed CRM ownership is validated for subsequent sends.
2. **Project-Scope Assignment Validation**:
   - *Test*: A User, Membership, or EmailAccount from another project is rejected for workflow and campaign dispatch.
3. **EMAIL account selection and workflow affinity**:
   - *Test*: Given Alex has three eligible EmailAccounts with distinct reserved usage, resolve the configured least-reserved account and persist it on the workflow execution; a second independent workflow run may resolve a different account.
4. **EMAIL capacity deferral**:
   - *Test*: When all eligible EMAIL accounts reach configured limits, defer to the next eligible contact-local send window and report the capacity reason.

#### Target File: `apps/api/src/services/__tests__/AgentService.test.ts`
1. **EmailAccount sender identity in Agent Trigger**:
   - *Test*: Verify `triggerAgentAsync` sends the selected EmailAccount sender identity (`from`, `fromName`, optional `replyTo`) and owner email only; it must not depend on User persona metadata.
2. **Koda Callback Execution**:
   - *Test*: Validates `{ success: true, type: "completed", data: { subject, body } }` updates step to `COMPLETED` and invalidates token.

---

### B. Integration Tests

#### Target File: `apps/api/src/__tests__/integration/team-workflows.test.ts`
1. **Full Two-Tier Multi-User Workflow Cadence**:
   - *Setup*: Seed Team with 2 Members (Alex and Sarah), each with 2 EmailAccounts. Ingest 4 contacts.
   - *Execution*:
     - Step 1 assigns 2 contacts to Alex and 2 contacts to Sarah.
     - For Alex's contacts, first cold send selects an EmailAccount and stores it on each workflow execution.
     - Step 2 (3-day delay) executes follow-up.
   - *Assertion*:
     - Every contact retains their assigned Team Member persona.
     - Follow-up emails are dispatched from the exact same EmailAccount assigned to that workflow execution.
     - Follow-up emails include `In-Reply-To` and `References` matching Step 1's `messageId`.
     - Output copy matches JIT Agent callback output.

---

### C. Edge Cases & Error Handling Tests

1. **Assigned EmailAccount Paused During Mid-Cadence Delay**:
   - *Condition*: A workflow execution completes Step 1 using an EmailAccount. During a 3-day delay, that account is marked `PAUSED`.
   - *Assertion*: Step 2 is deferred and cannot dispatch from another account automatically. The system records the pause reason and requires operator action or the explicitly configured restart/new-thread policy before reassignment.
2. **Frappe CRM Pre-Assigned Lead Owner**:
   - *Condition*: Contact ingested with `user: "alex@company.com"`.
   - *Assertion*: Contact immediately bypasses Tier 1 rotation and is bound to `User(email: "alex@company.com")`.

---

## 7. Assets & Environment

### Configuration & Environment Variables
- `AGENTS_ENABLED`: Boolean (default `true`).
- `DEFAULT_AGENT_TIMEOUT_SECONDS`: Number (default `1800` = 30 minutes).
- `DEFAULT_MAILBOX_DAILY_QUOTA`: Number (default `40`).
- `MAX_MAILBOX_DAILY_QUOTA`: Number (default `100`).
- `DEFAULT_TEAM_MIN_SPACING`: Number (default `360`).
- `DEFAULT_TEAM_MAX_SPACING`: Number (default `720`).

---

## 8. Workflow Diagrams

### Two-Tier Resolution & Asynchronous Callback Lifecycle

```mermaid
sequenceDiagram
    autonumber
    participant Step as Workflow Execution (Step: SEND_EMAIL)
    participant Sender as EmailAccountService (Membership and EmailAccount selection)
    participant Agent as External Agent / Koda
    participant CRM as Frappe CRM
    participant API as POST /callbacks/agents
    participant SMTP as Per-account SMTP

    Step->>Sender: Resolve CRM-assigned User identity and eligible EmailAccount
    Note over Sender: Honor Contact CRM user affinity; validate project Membership, EMAIL domain/account readiness and capacity
    Sender-->>Step: Returns { ownerEmail, emailAccount }

    Step->>Step: Generate UUIDv4 callbackToken
    Step->>Agent: POST Agent URL (contact, ownerEmail, emailAccount, sequence, Koda webhook block)
    Agent-->>Step: HTTP 200/202 Accepted (Immediate < 100ms)
    Step->>Step: Status = WAITING (Zero threads blocked)

    Note over Agent: Asynchronous Deep Research (Takes 45s)
    Agent->>CRM: Query Frappe CRM for customer notes
    Agent->>Agent: Prompt LLM with Persona + CRM Intel

    Agent->>API: POST callbackUrl with { success: true, type: "completed", data: { subject, body } }
    API->>Step: Store generated copy & status = COMPLETED
    API-->>Agent: HTTP 200 acknowledgment

    Note over Step,SMTP: Target behavior after durable continuation and dispatch gates are complete
    Step->>SMTP: Submit from sticky EmailAccount during allowed send window
```

---

## 9. Scope Clarification and Production-Grade Extension: Workflows and Broadcast Campaigns

This section is authoritative where earlier sections conflict. Campaigns remain one-time marketing/broadcast sends. They receive only sender rotation over project Membership and EmailAccount records, plus optional JIT content generation. Workflows are the cold-outreach engine and own multi-touch cadence, workflow-run state, reply stopping, and run controls. `Contact.userId`/`Contact.user` remain CRM-level owner identity; workflow EmailAccount assignment is scoped to `WorkflowExecution.emailAccountId`/`WorkflowExecution.emailAccount` or an individual campaign `Email`. Do not add cadence or implicit reply-stop behavior to campaigns.

### 9.1 Product boundary

| Surface | In scope | Explicitly out of scope |
|---|---|---|
| Broadcast Campaign | Select a fixed sender or rotate across eligible project Membership/EmailAccount records; optionally generate one shared campaign message via Agent; preserve existing audience, schedule, status, and aggregate reporting. | Multi-step cadence, workflow-run lifecycle, workflow reply-stop behavior. |
| Workflow cold email | Use `SEND_EMAIL` with fixed/rotating EmailAccount and template/JIT Agent; preserve CRM `Contact.userId`/`Contact.user`; scope sticky account affinity to `WorkflowExecution.emailAccountId`/`WorkflowExecution.emailAccount`; enforce cold schedule, suppression, thread continuity, and final-send guard; stop the correlated workflow execution on human reply. | Changes to broadcast campaign lifecycle or campaign statuses. |
| Shared infrastructure | Project-scoped EmailAccount and Agent resources, sender eligibility/capacity primitives, provider delivery, inbound event correlation, and project safety controls. | Persisted sender-pool model or a generic account abstraction shared with future channels. |

### 9.2 Data model amendments

#### Project-scoped `EmailAccount`

Create one project-scoped `EmailAccount` model for verified email sender identities. Keep this model explicitly email-specific; do not add a generic channel discriminator or shared account table. Future WhatsApp support, if approved, will introduce a separate `WhatsAppAccount` model with WhatsApp-specific identity, provider credentials reference, limits, status, and lifecycle. It will not reuse EmailAccount fields or inherit SES, email-domain, Reply-To, or email-thread behavior.

EmailAccount fields: `id`, normalized `from`, optional `fromName`, optional `replyTo`, email provider identifier initially `AWS_SES`, optional `dailyLimit`, `EmailAccountStatus`, `statusReason`, `projectId`, owner `userId`, verified `domainId`, and timestamps. Use project/user/domain relations with project-scoped validation. Enforce uniqueness on `[projectId, from]`; index `[projectId, status]`, `[userId, status]`, and `[domainId]`. Do not relate EmailAccount to Contact. Workflow executions reference their sticky account, and sent Email records retain account attribution/snapshots. Do not create a campaign-recipient ledger.

#### Shared `Agent`

Keep a project-scoped `Agent` resource reusable by workflows and campaigns. Agent configuration stores endpoint, encrypted/secret-managed credentials reference, timeout/retry policy, contract version, and fallback policy. The execution and generated result are always scoped to a concrete workflow step execution or campaign generation execution; do not store one mutable generated subject/body on Agent or Template.

#### Workflow cold-email state

- Keep `WorkflowExecution` as the per-contact workflow run. Add nullable `emailAccountId` plus `emailAccount` relation for sticky EmailAccount affinity, pause/stop reason, and run-level next-action state. Keep CRM owner identity only on `Contact.userId`/`Contact.user`.
- Keep `WorkflowStepExecution` as the individual node execution. Store Agent callback lifecycle, validated JIT output reference/snapshot, timeout, idempotency identity, and error state here.
- Link every workflow `Email` to the exact `WorkflowExecution` and `WorkflowStepExecution`, selected `EmailAccount`, and immutable sender/account snapshot.
- A correlated human reply to a workflow-sent email atomically marks that `WorkflowExecution` stopped/replied and invalidates or cancels its pending cold-email touches. This default does not stop unrelated executions for the same contact. Project-level unsubscribe, complaint, or permanent suppression blocks all relevant cold sends through the shared eligibility gate.

#### Campaign broadcast recipient state

The existing `Campaign` remains the broadcast parent/configuration. Add only optional sender selection across eligible project Membership/EmailAccount records and JIT Agent configuration. Preserve campaign statuses and one-shot audience semantics. Do not add a campaign-recipient ledger; use existing `Email` rows for sent-recipient identity, selected EmailAccount snapshot, and delivery state, and API/job operational results for pre-send failures.

Campaign JIT generation is campaign-specific, not a shared workflow lifecycle. Default to one shared campaign subject/body generated and validated before broadcast dispatch. Persist generation state in existing campaign/job state if it can safely represent pending/completed/failed/fallback and idempotent callbacks; add a campaign-specific generation model only if existing records cannot represent that distinct lifecycle. Never use `WorkflowStepExecution` for campaign generation.

#### Reservation and dispatch history

Capacity accounting must distinguish reservations from provider-accepted sends. Prefer existing queue/throttle/Redis atomic-claim patterns initially. Add a durable reservation model only if implementation analysis proves Redis/queue state cannot recover capacity safely; if required, reference one existing send context (workflow step execution or Email) without adding a campaign-recipient model. Document expiry, release, consumption, and reconciliation semantics.

Use the existing `Email` as the actual message record, with `emailAccountId`, sender persona snapshot, campaign or workflow linkage, provider message ID, delivery state, and thread headers. For campaigns, this Email row is the recipient send record and snapshots the selected EmailAccount for that recipient. Pre-send skips/deferred outcomes are API/job operational results; do not add a campaign-recipient or dispatch-decision ledger in this scope unless a later approved requirement demonstrates existing records cannot satisfy a concrete operational need.

#### Reply event scope

Persist/deduplicate inbound provider events by provider/account event identity and correlate them to the original sent email. The processor applies scope-aware effects:

1. Human reply to workflow email: stop the matching workflow execution.
2. Reply to broadcast campaign email: update recipient/email activity only; do not invent a follow-up cadence or stop unrelated workflow executions by default.
3. Unsubscribe/complaint/permanent suppression: update the authoritative project/contact eligibility state and prevent future eligible marketing/cold sends as applicable.
4. Automated reply: record/classify; do not trigger human-reply stop unless the configured policy says to stop on auto-reply.

### 9.3 Step and campaign configuration contracts

#### Workflow `SEND_EMAIL`

Use a versioned discriminated config, validated on save and again at runtime:

- `content.mode`: `TEMPLATE` or `AGENT`; template/agent identifier; fallback behavior.
- `sender.mode`: `FIXED` or `ROTATE`; fixed EmailAccount or eligible project Membership/EmailAccount selection constraints; policy such as weighted or least-reserved. No persisted sender-pool entity. Cold outreach preserves CRM `Contact.userId`/`Contact.user` and stores sticky EmailAccount affinity on `WorkflowExecution.emailAccountId`/`WorkflowExecution.emailAccount`.
- `delivery.mode`: ordinary workflow email versus cold outreach, so cold-only scheduling/thread/reply behavior is explicit and existing workflow sends retain compatibility.
- Cold delivery settings: contact timezone source/fallback, weekdays/window, pacing policy, thread behavior, and reply-stop default enabled.
- Runtime invariant: suppression, project/workflow/EmailAccount pause, sender readiness, idempotency, and final eligibility are non-bypassable regardless of config.

Use `Contact.userId`/`Contact.user` to resolve the CRM-aligned User identity. For workflow cold sends, resolve the EmailAccount from `WorkflowExecution.emailAccountId`/`WorkflowExecution.emailAccount`; if unset, select an eligible EmailAccount for that User and project and persist it on the workflow execution. A paused EmailAccount defers the run; do not silently switch mid-thread. For campaign broadcasts, select per recipient send and store the EmailAccount/sender identity snapshot on the resulting `Email` row. Never persist EmailAccount affinity on Contact.

#### Broadcast `Campaign`

Add optional campaign-level sender-selection configuration over eligible project Membership and EmailAccount records, plus optional `agentId`/JIT generation settings. Do not add a SenderPool model, workflow execution fields, cold sequence config, or reply-stop flags to Campaign. Resolve an EmailAccount per recipient send using configured eligible members, readiness, and capacity. Persist sender attribution on the resulting `Email` snapshot. If campaign copy is JIT, generation completes and is validated before sending starts; failure leaves the broadcast unsent/paused with an actionable API error, not partially generated copy.

### 9.4 P1 UI flow requirements — explicitly deferred from P0

P0 has no dashboard, campaign-editor, settings-page, or workflow-editor UI changes. P0 is an API/runtime integration phase: external services configure Plunk through authenticated APIs and operate it through API status/control endpoints. This is intentional: Plunk first proves the engine through service integrations; API contracts become the stable boundary consumed by the later UI. The following UI is P1, after the API engine is stable and its integration contracts pass production-like tests. P1 must call the same APIs and must not introduce a separate business-logic path.

#### Shared EmailAccount settings

Show EmailAccount `from`, `fromName`, optional `replyTo`, owner, verified domain, readiness, status/reason, email-specific limits, usage/reservations, recent SES health events, and pause/resume/remove-from-rotation actions. Future WhatsAppAccount setup belongs to its own future UI and lifecycle.

#### Shared Agent settings

Show configured endpoint, contract version, timeout, secret-configured indicator (never reveal secret), health/last invocation, and failure/fallback history. Test configuration with a safe test payload and redact secrets in preview/logs.

#### Workflow editor/run inspector

`SEND_EMAIL` step UI has content mode (template/JIT Agent), sender mode (fixed/rotation), EmailAccount constraints, sticky-run behavior, schedule, and reply-stop summary. Workflow run inspector shows selected persona/Email account, node timeline, generated-copy status, provider result, next due touch, reply-stop event, and defer/failure reason. Include execution pause/resume/cancel controls with explicit effect on queued steps.

#### Campaign editor/monitoring

Campaign UI adds only sender rotation selection and optional JIT copy generation; preserve current broadcast composition and reporting. Preflight validates eligible project members/EmailAccounts, capacity policy, verified email domain, and campaign-level JIT completion before dispatch. Existing Email detail shows the chosen EmailAccount and delivery outcome. Do not show sequence/cadence/reply-stop controls in this UI.

### 9.5 Required plan/file-tree additions

Add these planned artifacts (exact names may follow existing repository conventions):

- Database: `EmailAccount` and `Agent`; future WhatsApp requires a distinct `WhatsAppAccount`. Add optional campaign-generation or reservation records only where existing campaign/job, Email, queue, or Redis state cannot safely own the lifecycle; inbound event idempotency/correlation only if not handled by existing Email/Event records.
- API services: keep EmailAccount configuration, credential lifecycle, and IMAP synchronization in `EmailAccountService`; keep SMTP delivery and inbound message lifecycle in `EmailService`; retain `AgentService`, campaign-specific JIT orchestration in `CampaignService`/campaign processor, and workflow cold behavior in `WorkflowExecutionService`. Do not split these email domains into overlapping services without an approved independent lifecycle boundary.
- Controllers: inbound provider event endpoint only if the current SES webhook path cannot provide required correlation/deduplication; maintain authenticated, project-scoped CRUD for email accounts and agents. Sender rotation is computed from Membership and eligible EmailAccounts; no sender-pool model or endpoint.
- P1 Web only: campaign create/detail updates limited to sender rotation/JIT; workflow `SEND_EMAIL` dialog and run inspector; EmailAccount and Agent settings. Label these records “Email accounts.” No frontend files are modified in P0.
- Tests: campaign sender-rotation broadcast tests and campaign-level JIT generation tests, separately from workflow cold cadence/reply-stop tests.

Use `Contact.userId`/`Contact.user` for CRM-level owner identity. Store sticky workflow EmailAccount affinity through `WorkflowExecution.emailAccountId`/`WorkflowExecution.emailAccount`; store campaign account attribution on each existing `Email` row. Do not add an EmailAccount foreign key to Contact or a campaign-recipient ledger.

### 9.6 Revised test matrix and release gates

#### Shared infrastructure tests

- Sender rotation over project Membership and EmailAccounts excludes paused, unverified, unhealthy, wrong-project, and capacity-exhausted accounts with stable reason codes.
- Concurrent campaign and workflow reservations cannot exceed EmailAccount capacity; duplicate jobs cannot consume the same reservation twice.
- Release/expiry/reconciliation covers cancellation, queue retry, provider timeout, provider rejection, and process crash.
- Project isolation: a campaign/workflow cannot select another project’s EmailAccount, Agent, User, Membership, or Domain.
- Secrets never appear in API responses, logs, callback URLs, test payload output, or error details.

#### Workflow-specific tests

- `SEND_EMAIL` template and JIT modes each validate configuration and outputs.
- First cold send uses `Contact.userId`/`Contact.user`, resolves/persists `WorkflowExecution.emailAccountId`/`WorkflowExecution.emailAccount`, and later sends in that run reuse the same User identity, EmailAccount, and email thread headers.
- Changing contact CRM owner is project-authorized and audited; existing email sender snapshots remain unchanged. Independent workflow runs may use distinct EmailAccount assignments.
- Human reply correlated to one workflow email stops only that execution and prevents queued follow-ups; duplicate inbound events are idempotent.
- Unsubscribe, complaint, and hard bounce prevent workflow cold sends across runs; transient bounce follows bounded retry policy.
- Reply between enqueue and provider submission blocks sending; reply after provider submission begins is recorded and blocks subsequent touches.
- A paused sticky EmailAccount defers the workflow execution and surfaces operator resolution; no silent account switch or thread break.

#### Campaign-specific tests

- Campaign retains existing broadcast audience, state transitions, and metrics when fixed sender mode is used.
- Campaign sender rotation chooses an eligible EmailAccount per recipient according to configured policy; the chosen account is visible through the existing Email record.
- EmailAccount/policy changes during queueing are rechecked before provider submission; invalid recipients and exhausted capacity produce API/job outcomes without corrupting campaign totals or creating a recipient ledger.
- Campaign JIT runs once at campaign-generation scope by default, validates before any recipient dispatch, handles callback replay/timeout/fallback, and cannot cause partial sends with inconsistent content.
- Campaign inbound reply event updates message/recipient activity but does not stop unrelated workflow executions.
- Regression tests prove campaign broadcast behavior unchanged for campaigns that do not opt into sender rotation or JIT.

#### P0 API/runtime release criteria — no UI dependency

- External integrations can create/update/list EmailAccounts and Agents through authenticated, project-scoped APIs; sender rotation is configured from Membership/EmailAccount references; secrets are protected and status is inspectable through APIs.
- Workflow cold-send invariants pass for all send paths, including final suppression and pause checks, reply-stop, callback validation, thread consistency, idempotency, and durable outcome recording.
- Campaign sender-rotation/JIT are opt-in, API-configurable, and do not alter existing broadcasts by default.
- API controls can pause/cancel/resume supported work and query recipient/run outcomes without dashboard UI.
- No dispatch path can bypass project isolation, sender readiness, quota reservation, or idempotency.
- Existing transactional, workflow, and campaign regression suites pass; shared/workflow/campaign-specific API integration tests pass.
- P0 is complete when connected services can operate and diagnose the engine using APIs and structured logs without relying on Plunk dashboard changes.

### 9.7 Updated implementation order and phases

#### P0 — service integration / API engine only

1. Resolve model/source-of-truth boundaries and add project-scoped EmailAccount and Agent resources; derive sender rotation from Membership and eligible EmailAccounts without a sender-pool model. Add reservation or inbound-event records only when existing primitives cannot safely own that state.
2. Implement authenticated APIs for EmailAccount and Agent configuration, with project isolation, validation, secret handling, and status/control endpoints. Future WhatsAppAccount API/configuration is separate and out of scope.
3. Implement EmailAccount resolution and capacity reservation, final eligibility, API pause/cancel/resume controls, and queryable dispatch outcomes.
4. Extend workflow `SEND_EMAIL` API/runtime with versioned JSON config for template/JIT and fixed/rotation modes; use `Contact.userId`/`Contact.user` for CRM owner identity and persist sticky `WorkflowExecution.emailAccountId`/`WorkflowExecution.emailAccount`; implement implicit reply-stop for the correlated workflow execution.
5. Add campaign opt-in sender rotation over project Membership/EmailAccounts while preserving broadcast semantics and snapshotting the selected account on existing `Email` records only.
6. Add campaign-level JIT generation and API preflight/status; require validated generation before any recipient dispatch.
7. Complete API contract, security, concurrency, callback replay, inbound reply, campaign broadcast, and regression tests. Release-gate workflow and campaign features independently. No UI changes in this phase.

#### P1 — full UI usage

8. Add EmailAccount and Agent settings UI, workflow send-step configuration and run inspector, and campaign sender-rotation/JIT configuration and Email outcomes. If WhatsAppAccount is later approved, add separate UI for that distinct model.
9. Add UI authorization, validation, accessibility, empty/error/loading states, and end-to-end tests while retaining all P0 API/runtime release gates.

---

## 10. Naming, Model-Boundary, and Scope Decisions — Authoritative Corrections

This section supersedes conflicting earlier draft text. Implementers must follow these decisions.

### 10.1 Product scope and P0/P1 boundary

- P0 is API/runtime only; no frontend files or UI modifications are part of P0. External systems configure and operate Plunk through authenticated, project-scoped APIs and inspect results through API responses and structured logs.
- P1 adds the UI and must call the same API/runtime contracts. It must not duplicate business logic.
- Workflows provide the cold-email sequence engine. Campaigns remain broadcasts and receive only optional sender selection from eligible project members/EmailAccounts and optional JIT content generation. Do not add cold cadence, workflow enrollment, sticky workflow lifecycle, or implicit reply-stop behavior to campaigns.

### 10.2 Separate CRM owner from channel-specific account assignment

- Preserve only `Contact.userId`/`Contact.user` as CRM-level owner identity. Do not add an EmailAccount foreign key to Contact.
- Model the current email sending identity as `EmailAccount`; do not add a generic cross-channel account model. If WhatsApp is implemented later, add a distinct `WhatsAppAccount` with WhatsApp-specific provider, credentials, limits, and lifecycle semantics. Do not force either model into a shared table or schema unless a future ADR establishes genuinely shared behavior.
- Workflow cold-email account affinity belongs to `WorkflowExecution.emailAccountId`/`WorkflowExecution.emailAccount`, so each independent run can use its own EmailAccount while retaining it across follow-up steps.
- Campaigns remain broadcasts. Select an eligible `EmailAccount` per recipient send and snapshot its identity on the existing `Email` row; do not create a campaign-recipient ledger or campaign-wide sticky account assignment.
- Resolve an external CRM owner to a `Membership` in the contact's project. Honor a valid owner; if absent/invalid, use the documented eligible-member rotation and return an inspectable reason.
- A contact may share CRM owner affinity across workflows/campaigns while each workflow execution and campaign Email records the actual account and sender snapshot.

### 10.3 No campaign-recipient ledger

- Do not add a campaign recipient ledger or campaign enrollment model.
- Use existing `Email` rows as campaign recipient delivery records: each sent/attempted recipient has campaign/contact linkage, provider status/message ID, `emailAccountId`, sender snapshot, idempotency identity where supported, and failure details. Existing campaign aggregate counters remain the broadcast summary.
- Pre-send skips/deferred outcomes that have no `Email` row must be represented in existing campaign/job/API operational reporting without introducing a durable recipient table. If a future requirement proves a durable per-recipient ledger necessary, it requires a separate approved model change; it is not part of this plan.

### 10.4 Separate product lifecycle; share only infrastructure primitives

- `EmailAccount` and `Agent` are project-scoped resources, but campaign and workflow generation/delivery lifecycle state is not shared in a polymorphic model. Future `WhatsAppAccount` is a separate channel-specific model; do not introduce a generic account abstraction in this plan.
- Workflow Agent invocation/callback state belongs to `WorkflowStepExecution`.
- Campaign-level JIT generation, if asynchronous, belongs to a campaign-specific generation record or existing campaign/job state only if it can durably represent pending/completed/failed/fallback generation. Do not add workflow execution fields to `Campaign` or campaign generation fields to workflow execution.
- Shared services are limited to genuinely reusable primitives: project-scoped EmailAccount eligibility/resolution, capacity reservation, provider dispatch, and secret-safe Agent invocation/callback verification where lifecycle contracts match. Keep workflow orchestration in `WorkflowExecutionService`; campaign orchestration in `CampaignService`/campaign processors; keep campaign and workflow state transitions separate.
- Do not create `SenderPool`/`SenderPoolMember` models. Sender rotation is resolved from project `Membership` and eligible EmailAccounts. WhatsApp sender selection, if later implemented, will use WhatsAppAccount-specific membership/eligibility rules.

### 10.5 Naming conventions and migration conventions

- Prisma model names are singular PascalCase; table mappings are plural snake_case (`EmailAccount` → `email_accounts`, `Agent` → `agents`). Enums are PascalCase with uppercase enum values. Field and relation names use camelCase.
- API type modules use lowercase singular domain filenames under `packages/types/src/api/`: `email-account.ts`, `agent.ts`, `callback.ts`; workflow step types belong in `packages/types/src/workflows/`.
- Export descriptive data-contract names consistent with existing conventions: `CreateEmailAccountData`, `UpdateEmailAccountData`, `EmailAccountListItem`/`EmailAccountResponse` only where needed, `CreateAgentData`, `UpdateAgentData`, `AgentResponse`, and `AgentCallbackPayload`. Avoid vague `DTO` suffixes unless a real projection needs one. Keep API input types separate from Zod validators.
- Controllers use existing PascalCase plural resource filenames (`EmailAccounts.ts`, `Agents.ts`, `Callbacks.ts`); services use PascalCase `*Service.ts` names. Use `EmailAccountService` for email-account lifecycle, not generic channel/account services.
- Prisma migrations use timestamped directories with concise snake_case intent names. The migration must be generated/validated through the repository’s Prisma workflow; do not hard-code an obsolete date/path in the blueprint.
- File trees are repository-relative (`packages/...`, `apps/...`), never absolute developer-machine paths.

### 10.6 Explicit workflow JSON step contracts

`WorkflowStep.config` remains the persisted configuration boundary, matching the existing schema. Add explicit typed, versioned discriminated contracts and Zod validation for workflow `SEND_EMAIL`; do not scatter workflow-only agent/sender behavior onto `Template` or `Campaign`.

- Contract includes a version field and explicit `content` mode (`TEMPLATE` or `AGENT`), template/agent identifier, explicit `sender` mode (`FIXED` or project Membership/EmailAccount rotation), and cold-delivery options such as schedule, thread policy, and reply-stop behavior.
- Validate on workflow create/update and again immediately before execution. Reject unknown/invalid enum combinations, missing IDs, invalid project references, and contradictory sender/content settings.
- Keep relational columns only for query-critical or referential-integrity-critical data. If `agentId` remains on `WorkflowStep`, make it the sole source of truth and define the JSON schema as containing the same versioned contract without a duplicate independent Agent ID; preferred default is the config JSON reference validated against the same project.
- Existing workflow steps without a version continue to parse as the legacy config shape and retain current behavior. New cold mode is opt-in and must not change existing `SEND_EMAIL` semantics.

### 10.7 Project scoping and authorization invariant

Every API and service operation must derive `projectId` from authenticated project context and scope all database reads/writes to it. Never trust caller-provided project IDs without confirming ownership/access.

- EmailAccount creation/update: selected `userId` must have `Membership(projectId,userId)`; `domainId` must belong to the same project and `address` must belong to that verified domain; uniqueness is project/address scoped.
- Agent create/update/read/delete: Agent is always constrained by `projectId`; callbacks resolve the project and target execution from the server-side callback credential, not payload metadata.
- Workflow step config: referenced template, Agent, EmailAccount, and user/Membership must belong to the workflow’s project. Validate during save and runtime to protect against stale/deleted references.
- Campaign sender/JIT config: selected Agent and eligible Memberships/EmailAccounts must belong to the campaign’s project. Campaign recipient Contact and Email project IDs must match campaign project.
- Email dispatch and inbound event correlation: enforce matching project IDs among Email, Contact, campaign/workflow, EmailAccount, and inbound provider identity. Reject cross-project references with a stable authorization/validation error.
- Add indexes/compound uniqueness for project-scoped access and tests proving cross-project IDs cannot be used even when valid UUIDs.

### 10.8 Terminology and wording corrections

Use these terms consistently throughout the plan:

- **Workflow execution** or **workflow run** for one contact’s workflow lifecycle; do not call it campaign enrollment.
- **Campaign recipient email** for a broadcast recipient’s existing `Email` record; do not call it a campaign enrollment or ledger.
- **EmailAccount** for an email sending identity; use “Email account” in UI copy. A future WhatsApp integration gets a distinct `WhatsAppAccount` model and terminology.
- **Sender rotation** for selection across eligible `Membership` users and their EmailAccounts. Do not refer to a generic channel-account model or a persisted sender-pool model.
- **JIT generation** for Agent-produced content; specify workflow step execution vs campaign generation context whenever describing state.
- Correct stale references to campaign kill switches in workflow-only P0 requirements: campaign pause applies only to broadcast campaigns; workflow pause applies to workflow runs. Avoid phrases that imply campaign sends use cold sequence rules.

### 10.9 Service/model minimization and API-first deliverables

- Add only durable models that own distinct lifecycle/state not safely represented by existing records. `EmailAccount` and `Agent` are planned resources. A reservation model is justified only if it provides durable cross-worker capacity claims/reconciliation beyond current Redis counters; otherwise use existing queue/throttle patterns. A callback event model is justified only if replay/idempotency state is not already safely persisted on step execution/Email/Event.
- Keep service boundaries aligned to existing Plunk patterns: `EmailService` for email message lifecycle, SMTP dispatch, and inbound processing; `EmailAccountService` for account CRUD/readiness, credentials, Membership/account resolution, and IMAP synchronization; `AgentService` for Agent config/trigger/callback primitives; `WorkflowExecutionService` for workflow state transitions and stop-on-reply; and `CampaignService` plus campaign processor for broadcast flow. Keep workflow scheduling in workflow execution unless a separately reusable scheduling responsibility is established; avoid overlapping Team/SenderPool/Audit/Eligibility abstractions and do not add more email-related services.
- P0 deliverables are API schemas/types, endpoints, services/jobs, migrations, API tests, structured logs, and operational API queries. P1 alone includes frontend pages/components and UI tests.

---

## 11. Authoritative SMTP/IMAP Enterprise Transport Architecture

This section is the final authority for the cold-email transport and supersedes all earlier statements that cold-email EmailAccounts send through shared AWS SES credentials or receive replies through SES receipt rules. **Each EmailAccount represents a configured sending identity with its own authenticated SMTP and IMAP connection configuration.** SMTP is the outbound transport; IMAP is the inbound/reply transport. The existing SES integration remains unchanged for legacy transactional/campaign paths that are not explicitly migrated to EmailAccount delivery. SES bounce/complaint/open events must not be represented as available for SMTP/IMAP EmailAccounts unless a provider-specific event source is independently configured.

### 11.1 Enterprise architecture decision

- Use a per-account SMTP adapter for all EmailAccount cold-email sends. Account configuration includes SMTP host, port, TLS mode, username, auth mechanism, and an encrypted credential reference. Support `STARTTLS` and implicit TLS; never silently downgrade. OAuth2 may be added as a credential mechanism behind the same adapter contract, while initial password-based credentials should be restricted to provider-supported app passwords/SMTP credentials.
- Use a dedicated, independently deployable IMAP connector service for live connections. Each connector maintains IMAP IDLE sessions where supported, and performs bounded UID reconciliation on startup, after every reconnect/IDLE wakeup, and at a periodic interval. IMAP IDLE is a wake-up hint, not a durable event or substitute for UID scans.
- Use BullMQ for short-lived orchestration and durable processing: EmailAccount reconciliation requests, credential tests, IMAP-discovered message processing, quarantine replay, and periodic reconciliation. **Do not hold one BullMQ job active indefinitely for every IDLE socket.** BullMQ job locks and leases do not replace the database-backed EmailAccount synchronization lease.
- Use at-least-once discovery/processing with durable unique receipt keys and idempotent business effects. Do not claim exactly-once SMTP acceptance or exactly-once IMAP delivery.
- Deploy the IMAP connector separately from normal queue workers to scale persistent socket count, connection limits, and memory independently. It may share the API package and DB/Redis configuration but has its own process entrypoint, health probes, resource limits, and shutdown lifecycle. Existing queue worker bootstrap/shutdown is the repository pattern reference ([`worker.ts`](apps/api/src/jobs/worker.ts:1)); the current worker is a long-lived process but contains BullMQ workers, not persistent IMAP sessions.

### 11.2 Complete file and directory structure additions

```text
plunk/
├── packages/db/prisma/
│   ├── schema.prisma (M)
│   └── migrations/<generated_timestamp>_email_account_smtp_imap/ (+)
├── packages/shared/src/schemas/index.ts (M)
├── packages/types/src/api/email-account.ts (+ or M)
├── apps/api/
│   ├── package.json (M: SMTP/IMAP client dependencies, only after dependency review)
│   ├── src/
│   │   ├── app.ts (M: authenticated account CRUD/control and probe endpoints)
│   │   ├── controllers/EmailAccounts.ts (+ or M)
│   │   ├── services/
│   │   │   ├── EmailAccountService.ts (M: account lifecycle, protected credentials, IMAP synchronization)
│   │   │   ├── EmailService.ts (M: existing message orchestration plus SMTP transport and inbound lifecycle)
│   │   │   ├── SESService.ts (M only to preserve legacy route separation)
│   │   │   └── keys.ts (M only if Redis lock/queue keys are needed)
│   │   ├── jobs/
│   │   │   ├── email-processor.ts (M: route selected EmailAccount sends to SMTP)
│   │   │   ├── imap-reconcile-processor.ts (+)
│   │   │   ├── inbound-email-processor.ts (+)
│   │   │   ├── imap-listener.ts (+: dedicated connector process entrypoint)
│   │   │   └── worker.ts (M: register bounded BullMQ processors only)
│   │   ├── controllers/__tests__/EmailAccounts.test.ts (+)
│   │   ├── services/__tests__/
│   │   │   ├── EmailAccountService.test.ts (+)
│   │   │   └── EmailService.test.ts (M)
│   │   ├── jobs/__tests__/
│   │   │   ├── email-processor.test.ts (M)
│   │   │   ├── imap-listener.test.ts (+)
│   │   │   ├── imap-reconcile-processor.test.ts (+)
│   │   │   └── inbound-email-processor.test.ts (+)
│   │   └── __tests__/integration/
│   │       ├── agent-callbacks.test.ts (+)
│   │       ├── campaign-sender-rotation.test.ts (+)
│   │       ├── email-account-smtp.test.ts (+)
│   │       ├── imap-ingestion.test.ts (+)
│   │       ├── inbound-reply-stop.test.ts (+)
│   │       └── workflow-cold-email.test.ts (+)
├── docker-compose.yml (M: separate connector service and health configuration)
└── apps/wiki/content/docs/self-hosting/email-setup.mdx (M: SMTP/IMAP account requirements and legacy SES distinction)
```

Migration names are generated according to the repository Prisma workflow; the tree intentionally does not hard-code a date. Choose the IMAP/SMTP client libraries only after checking maintenance, TLS validation, IDLE support, timeouts, and license; do not assume an unlisted dependency is already installed. Current API dependencies include `mailparser` but no identified IMAP or SMTP client library ([`package.json`](apps/api/package.json:17)); `apps/smtp` is a Plunk SMTP submission relay, not the per-account outbound transport.

### 11.3 Data model and credential lifecycle

#### EmailAccount transport configuration

Add explicit transport fields or a versioned JSON configuration validated by Zod. Prefer relational/query-critical status fields and a versioned JSON object only for provider-specific connection settings. The canonical contract must express:

- SMTP: `host`, `port`, `security` (`TLS` or `STARTTLS`), `username`, `authMethod` (`PASSWORD` or `OAUTH2`), `credentialSecretRef`, and optional provider/preset identifier.
- IMAP: `host`, `port`, `security` (`TLS` or `STARTTLS` where supported), `username`, `authMethod`, `credentialSecretRef`, folder list (initially `INBOX`), and optional provider/preset identifier.
- `from` address must be authorized/validated against the authenticated SMTP account when the server supports a safe authenticated identity probe; otherwise mark verification as operator-confirmed/limited, not verified by assumption. Validate message From against EmailAccount.from at dispatch.
- Separate credential references by protocol by default. Reuse is permitted only through explicit reference equality and validated configuration, not by assuming credentials match.
- Add distinct account states for `REQUIRES_SETUP`, `VERIFYING`, `ACTIVE`, `PAUSED`, `AUTH_ERROR`, `CONNECTION_ERROR`, and `ERROR` (exact enum names must align with existing model conventions). Probe timestamps and redacted last failure category are operational fields; never persist raw server transcripts or passwords.
- Account status is eligible for sending only after SMTP test success and necessary EmailAccount IMAP synchronization checks. Inbound synchronization may be paused independently from outbound so an IMAP outage does not automatically invalidate SMTP, but reply-stop SLO breach must be visible and configurable as an account-level safety policy.

#### Durable EmailAccount synchronization, checkpoints, and receipts

An EmailAccount UID checkpoint cannot safely live only in Redis or a process. Add durable state (either separate models or a normalized model pair justified by independent lifecycle/query needs):

- `EmailAccountSyncState`: EmailAccount, folder, current `uidValidity`, `lastContiguousProcessedUid`, last successful scan, next reconciliation time, sync status, lease expiry/generation, and diagnostic cursor metadata. Unique on `[emailAccountId, folder]`; project/account indexes for operations.
- `InboundMessageReceipt`: EmailAccount, folder, `uidValidity`, UID, provider Message-ID, processing state (`DISCOVERED`, `PROCESSING`, `PROCESSED`, `IGNORED`, `QUARANTINED`), retry count, inbound Email relation if one is created, content object reference, and bounded error category. Unique `[emailAccountId, folder, uidValidity, uid]`; index by state/createdAt for backlog/drain tooling.
- Advance contiguous checkpoint only when all UIDs up to the advanced value are durably terminal. A poison item becomes `QUARANTINED` and terminal for cursor progression but remains replayable by operator action. Never skip a transient failure as terminal.
- Preserve original provider `Message-ID`, `In-Reply-To`, and `References` in structured inbound headers/metadata; outbound Message-ID is stored separately from SMTP server queue ID. Existing `Email.messageId` is currently described as SES Message ID and unique ([`schema.prisma`](packages/db/prisma/schema.prisma:628)); modify its semantics carefully or add distinct `providerMessageId`/`rfcMessageId` and `providerQueueId` fields to prevent conflating RFC Message-ID with SES IDs or SMTP response IDs.
- Add encrypted object-storage reference for raw MIME only if raw retention is approved. Default design stores bounded parsed content and the correlation headers; any retained raw MIME uses private bucket access, encryption, TTL/retention policy, maximum message/attachment limits, and no queue payload embedding.

#### Secrets

- `EmailAccountService` protects credential material through KMS-backed envelope encryption or an external secret manager. Persist ciphertext plus key version, or a secret-manager reference; never expose secret contents through API/list/detail/logs/errors. Keep this logic private to the EmailAccount domain service rather than creating a standalone `SecretService`.
- Support replace/rotate without returning the prior secret. Credential test uses transient secret access and redacted diagnostics. Deletion/revocation must disable account processing, close active sessions on lease refresh, and delete or revoke external secret material according to retention rules.
- API responses indicate only configured/verified state, auth mechanism, masked username, and timestamps. Enforce project membership/role authorization on secret mutations and test endpoints.

### 11.4 SMTP send flow and failure semantics

1. Existing queue processor performs final suppression, workflow-reply-stop, project/account pause, account readiness, quota reservation, and idempotency checks before transport. Legacy SES sends remain on their existing route when no EmailAccount cold-send context is present.
2. Load the scoped EmailAccount and secret reference; verify its project, active state, owner/member authorization, and configured `from` identity.
3. Build RFC-compliant MIME through existing MIME/header utilities; set a stable persisted RFC `Message-ID` before the network operation. Thread follow-ups use `In-Reply-To` and `References` from the prior outbound RFC Message-ID.
4. SMTP adapter connects with certificate/hostname validation, strict timeouts, correct TLS mode, authenticated identity, and bounded connection reuse. It rejects any From address not equal to the selected account’s configured identity unless an explicitly configured and validated alias policy allows it.
5. On definite successful SMTP acceptance, persist accepted timestamp, server response/queue identifier (if supplied), and state `ACCEPTED_BY_SMTP`. This is not equivalent to recipient delivery. Do not set SES-specific delivered/open/click/bounce fields from SMTP acceptance.
6. Classify failures: network/connect/temporary 4xx as bounded retry; authentication and configuration failures as account `AUTH_ERROR`/`CONNECTION_ERROR` with no rapid automatic retries; permanent recipient/server 5xx as non-retryable unless SMTP response semantics indicate transient; ambiguous timeout after DATA may have been accepted must not blindly resubmit without an explicit duplicate-risk policy. Record ambiguity and surface operator diagnostics.
7. Retry jobs preserve the same RFC Message-ID and Email identity. SMTP is not exactly-once; mark ambiguous outcomes distinctly and define whether to retry (at-least-once, duplicate risk) or hold for operator/provider reconciliation. Default enterprise behavior is hold ambiguous acceptance for bounded reconciliation/operator decision rather than automatic duplicate send.

### 11.5 IMAP connector, BullMQ roles, and reconciliation

#### Connector process lifecycle

- Dedicated process starts from an independent entrypoint and is separately deployed/scaled. It discovers active EmailAccounts through a bounded reconciliation loop, acquires/renews database-backed leases per account/folder, and opens IMAP sessions only for accounts it owns.
- Lease acquisition increments a fencing generation. Every checkpoint/receipt mutation includes the current generation and fails if the lease is expired/reassigned. Lease renewal cadence is shorter than lease TTL; session is closed when renewal fails. DB uniqueness remains the duplicate defense.
- Connector maintains a bounded number of open IMAP sessions per replica and per provider/EmailAccount. It uses jittered exponential reconnect, connection and command timeouts, TLS certificate validation, capability detection, IMAP IDLE where supported, and polling-only fallback where unsupported/unreliable.
- On startup/connect/reconnect: select folder, read UIDVALIDITY, perform UID catch-up from durable state, then enter IDLE. On IDLE notification: terminate IDLE cleanly, run a UID search/fetch discovery bounded by batch size, enqueue work, then re-enter IDLE. Periodically reconcile regardless of IDLE notifications and re-issue IDLE before server timeout.
- If UIDVALIDITY changes, create/advance an EmailAccount-folder UID epoch; never compare old UIDs with the new epoch. Rescan the folder within a documented lookback/available UID range and dedupe by RFC Message-ID where safe, while retaining UID-epoch receipt identity. Never silently assign a newly observed message to a previously processed UID.
- On Redis/BullMQ outage, do not advance durable processed checkpoints based only on volatile discovery. Stop/bound new discovery, close/retry cleanly if needed, and catch up from persisted cursor after queue recovery. Never grow an unbounded in-memory message buffer.
- Shutdown stops new discovery, exits IDLE, waits bounded time for in-flight enqueue/DB writes, closes sockets, releases leases, then exits. Connector readiness should fail when unable to own/refresh leases or connect to required dependencies; liveness must not fail merely because one EmailAccount is down.

#### BullMQ responsibilities

- `imap-reconcile` jobs are short, idempotent account/folder scans with deterministic IDs to coalesce duplicate wakeups; they find new UIDs and create receipt rows transactionally before enqueueing message processing.
- `inbound-email` jobs process a specific receipt key, fetch by UID when the lease/UID epoch remains valid or use encrypted raw MIME persisted during discovery, parse under limits, correlate and apply effects idempotently, then mark terminal state.
- Periodic repeatable jobs enqueue reconciliation for active accounts; connector IDLE notifications enqueue the same reconciliation task. Reconciliation job completion is bounded; it does not own the persistent IDLE connection.
- BullMQ retry/backoff handles transient job errors; database receipt uniqueness and state transitions prevent duplicate business effects. Poison messages move to durable `QUARANTINED` state and are not retried forever. Provide operator replay as a new job referencing the receipt, preserving audit history.
- BullMQ locks do not replace EmailAccount synchronization lease/fencing, and that lease does not replace BullMQ job idempotency. Keep queue payloads to identifiers and versioned metadata, never credentials or full MIME. Register the recurring reconciliation schedule with the existing repeatable-job setup in `app.ts`; do not add a separate scheduler source file.

#### Inbound processing and workflow stop

- Resolve the IMAP folder/recipient address to exactly one EmailAccount/project via its configured inbound identity; do not infer project membership from verified domain and fan one message out to every project. This explicitly replaces the current SES inbound behavior that maps verified domains to all matching projects ([`Webhooks.ts`](apps/api/src/controllers/Webhooks.ts:279)).
- Parse bounded MIME using existing `mailparser` dependency and sanitize HTML using existing sanitize-html patterns. Enforce maximum raw bytes, decoded body bytes, attachment count/size, nesting depth/time, and discard or quarantine malformed content.
- Create inbound `Email`/activity with source `INBOUND`, explicit account attribution, sender/recipient, parsed subject/body, original headers, receipt ID, and RFC message ID. Make event creation and receipt terminal transition transactionally idempotent to prevent duplicate `email.received` and workflow effects.
- Correlate using normalized `In-Reply-To` and `References` against the account/project-scoped outbound RFC Message-ID. Do not correlate by subject alone. Unmatched mail remains inbound activity and is inspectable; it must not stop arbitrary runs.
- Classify auto-replies using headers (`Auto-Submitted`, precedence/list headers) and conservative policy. Default: record auto-reply but do not stop as human response; account/workflow policy may opt to stop on any response. Do not auto-resubscribe a contact because an inbound message arrived; current SES handler passes `true` to `ContactService.upsert` ([`Webhooks.ts`](apps/api/src/controllers/Webhooks.ts:350)), which must not be copied into cold outreach inbound behavior.
- A confirmed human reply atomically marks only the correlated WorkflowExecution stopped/replied, invalidates pending touches, and is rechecked by final dispatch guard. Campaign response activity does not stop unrelated workflows. Unsubscribe/bounce/complaint semantics require explicit provider evidence; plain SMTP/IMAP does not provide SES-equivalent bounce/complaint callbacks.

### 11.6 System-wide impacts and migration compatibility

- `EmailAccountService` owns EmailAccount SMTP/IMAP readiness, credential lifecycle, connection testing, account/folder routing, synchronization state, and sender eligibility. It must not expose credentials to sender-selection or EmailService consumers.
- `EmailService` owns message construction/orchestration, selected-EmailAccount SMTP dispatch, and inbound email processing. Existing `SESService` remains for legacy email paths until separately migrated. Route by explicit send context/source and configured transport, not by implicit fallback. SES credentials are not a fallback when account SMTP fails.
- `email-processor.ts` retains shared gating, Email state, retry/idempotency, and queue contract; delegates transport. Existing SES transactional and campaign integration tests must remain unchanged for non-EmailAccount sends.
- Existing SES SNS inbound route remains for legacy SES receipt/events. It must not process EmailAccount IMAP messages, and no project fanout is allowed for IMAP recipients. Remove blueprint ambiguity: `EmailAccount.provider` describes SMTP/IMAP provider/connection preset, not AWS SES transport.
- `apps/smtp` is the SMTP relay **into Plunk**, not Plunk’s authenticated per-account SMTP client; do not reuse its inbound client authentication logic as EmailAccount credentials.
- Infrastructure adds connector process deployment, resource/health checks, secret encryption configuration, queue names, DB migration, metrics, alerting, and provider egress policy. Self-host documentation must explain outbound network access to configured SMTP/IMAP endpoints and credential requirements.
- Sending limits are per EmailAccount and must account for accepted SMTP submissions, not SES quota API. Do not query SES quota for this transport. Retain account-level manual pacing and provider configured caps.

### 11.7 File-by-file logical additions

| File | Purpose, contract, logic, and critical edge cases |
|---|---|
| `packages/db/prisma/schema.prisma` | Add EmailAccount transport/auth/readiness fields, EmailAccount synchronization state and inbound receipts; model uniqueness, project/account relations, deletion/retention behavior, and indexes. Keep RFC message ID distinct from SES provider ID. Handle account deletion with receipt/raw-data retention policy. |
| `packages/shared/src/schemas/index.ts` | Validate SMTP/IMAP host, port, TLS/auth combinations, folder names, credential mutation semantics, bounded limits, and project-safe account config. Reject plaintext credential echo or arbitrary unsupported modes. |
| `packages/types/src/api/email-account.ts` | Define create/update/probe/list response contracts; response never contains secret value, only configured/masked/status information. Distinguish replace-secret action from read shape. |
| `apps/api/src/services/EmailAccountService.ts` | Extend the existing domain service with project-scoped account CRUD/readiness, SMTP/IMAP credential protection and rotation, safe connection tests, account/folder configuration, IMAP leases/fencing, IDLE/polling reconciliation, UID checkpoints, and inbound receipt discovery. Keep credentials private; reject unsafe hosts and stale lease generations. Do not create separate secret/sync/lease/discovery services. |
| `apps/api/src/services/EmailService.ts` | Extend the existing domain service with shared message lifecycle, outbound SMTP dispatch, RFC Message-ID/thread headers, SMTP outcome classification, inbound MIME parsing/sanitization, deduped receipt processing, reply correlation, auto-reply classification, and matching workflow stop. Preserve legacy SES paths and avoid treating SMTP acceptance as delivery. Do not create separate transport/inbound services. |
| `apps/api/src/jobs/imap-listener.ts` | Independent long-running process; manages bounded EmailAccount IMAP sessions and synchronization leases, uses IDLE as wakeup, reconnects/reconciles, and shuts down gracefully. Liveness/readiness distinguish service health from individual EmailAccount failures. |
| `apps/api/src/jobs/imap-reconcile-processor.ts` | Bounded BullMQ reconciliation tasks; invoke `EmailAccountService` to discover UIDs, persist receipts, and enqueue processing; does not hold IDLE sessions. |
| `apps/api/src/jobs/inbound-email-processor.ts` | Process receipt IDs with bounded retries, quarantine terminal poison, update checkpoint safely; queue payload contains identifiers only. |
| `apps/api/src/jobs/email-processor.ts` | Preserve pre-send eligibility and legacy behavior; route cold EmailAccount delivery to SMTP and retain SES branch for unaffected sends. On ambiguous SMTP result apply explicit hold/reconcile policy, not blind retry. |

### 11.8 Mandatory testing and release gates

#### Unit tests

- SMTP TLS modes: valid STARTTLS and implicit TLS; reject invalid cert/hostname, downgrade, unsupported auth, wrong From, timeout, auth rejection, transient 4xx, permanent 5xx, accepted response, and ambiguous disconnect after DATA.
- Secret lifecycle: create/replace/mask/rotate/revoke, key-version mismatch, secret backend outage, authorization boundary, and no secret in serialization/log/error output.
- Lease concurrency: two connectors race; exactly one receives current fencing generation. Expired/stale generation cannot renew, advance cursor, or mark receipts; lease loss closes the socket.
- IMAP protocol: IDLE support and unsupported fallback, idle timeout/re-enter, wakeup reconciliation, dropped connection, server throttle, UIDVALIDITY change, UID gap, malformed response, large EmailAccount folder paging, and bounded concurrency.
- Receipt state machine: duplicate discovery, concurrent jobs, transient retry, poison quarantine, replay, terminal-state idempotency, contiguous checkpoint advancement with out-of-order completion.
- MIME/correlation: RFC header normalization/case/whitespace, multiple References, missing headers, malformed MIME, oversized body/attachments, HTML sanitization, attachment rejection, auto-reply headers, unmatched message, and cross-project IDs.
- SMTP acceptance state is not asserted as delivery; no SES delivery/open/bounce metrics are fabricated for SMTP accounts.

#### Integration tests

- Test SMTP adapter against a local controllable SMTP server with STARTTLS/auth and deterministic failure injection; assert persisted account, Email state, provider response, idempotency, and legacy SES non-regression.
- Test IMAP connector against a local controllable IMAP server or protocol fixture: discover existing UIDs at startup, IDLE wakeup, missed notification reconciliation, reconnect catchup, and UIDVALIDITY reset.
- Redis/BullMQ unavailable during IMAP discovery: no checkpoint loss; after recovery the connector re-discovers and exactly one inbound business event is committed.
- Multiple connector replicas competing for one EmailAccount/folder: only lease holder operates; forced lease expiry/failover rejects old fencing generation.
- Duplicate inbound jobs and message fetch retries: one inbound Email/event and one workflow-stop transition only.
- Reply correlated after follow-up enqueue but before final dispatch: provider is not called; reply after SMTP acceptance stops later touches and records race.
- Project isolation: EmailAccount, credential, IMAP receipt, inbound Email, contact, and workflow execution cannot cross projects.
- Existing SES SNS tests and `delivery.test.ts` pass unchanged for legacy routes.

#### Release gates and operational tests

- Load test target connection count, EmailAccount churn, reconnect storm, UID backlog, provider per-account limits, DB pool utilization, Redis queue growth, and shutdown under active IDLE sessions. Define numeric SLOs before production release (reply-detection latency, backlog age, connector availability) and alert thresholds.
- Chaos test Redis interruption, DB failover, process kill, network partition, provider auth rotation, TLS failure, and object-storage outage if raw MIME retention is enabled.
- No release until ambiguous SMTP result policy is approved, every EmailAccount secret is protected, stale lease fencing is proven, checkpoint recovery is proven, and legacy SES regression tests pass.

### 11.9 Mermaid architecture and message lifecycle

```mermaid
flowchart LR
    SMTPJob[Email send job] --> Gate[Final eligibility and quota gate]
    Gate --> SMTP[Per account SMTP transport]
    SMTP --> EmailDB[Persist accepted or ambiguous outcome]
    SMTP --> Provider[Email provider]
    Provider --> IMAP[Dedicated IMAP connector]
    IMAP --> Lease[EmailAccount lease and fencing]
    IMAP --> Idle[IMAP IDLE wakeup]
    Idle --> Recon[BullMQ bounded reconciliation]
    IMAP --> Recon
    Recon --> Receipt[Durable UID receipt]
    Receipt --> Queue[BullMQ inbound processing]
    Queue --> Parse[Bounded MIME parse and sanitize]
    Parse --> Correlate[Message ID thread correlation]
    Correlate --> Stop[Stop matching workflow execution]
    Correlate --> Activity[Persist inbound activity]
```

```mermaid
sequenceDiagram
    participant Connector as IMAP connector process
    participant IMAP as Email provider IMAP
    participant DB as PostgreSQL EmailAccount sync state
    participant Redis as BullMQ and Redis
    participant Processor as Inbound processor
    participant Workflow as Workflow runtime

    Connector->>DB: Acquire lease and fencing generation
    Connector->>IMAP: TLS connect, select folder, read UIDVALIDITY
    Connector->>DB: Load contiguous UID checkpoint
    Connector->>IMAP: Reconcile UIDs above checkpoint
    IMAP-->>Connector: New UID set
    Connector->>DB: Insert unique inbound receipts
    Connector->>Redis: Enqueue receipt IDs
    Connector->>IMAP: Enter IDLE
    IMAP-->>Connector: EmailAccount folder changed notification
    Connector->>IMAP: Exit IDLE and reconcile UIDs
    Processor->>IMAP: Fetch message by UID when needed
    Processor->>DB: Persist parsed inbound activity and correlation
    Processor->>Workflow: Atomically stop only correlated run
    Processor->>DB: Mark receipt terminal and advance contiguous checkpoint
```

### 11.10 Updated execution order

1. ADR/product contract: freeze account auth mechanisms, secret backend, SMTP ambiguity policy, inbound retention, auto-reply policy, and reply-stop SLO.
2. Implement encrypted credential references, project-scoped EmailAccount SMTP/IMAP config, validation, safe connection probes, and status APIs.
3. Implement SMTP transport adapter and dispatch routing while preserving SES behavior for legacy sends; add stable RFC Message-ID and SMTP result states.
4. Add durable EmailAccount sync state, leases/fencing, inbound receipts, queue definitions, and retention policy migration.
5. Implement bounded IMAP discovery, IDLE wake-up plus periodic/startup/reconnect reconciliation, UIDVALIDITY epochs, and dedicated connector process.
6. Implement BullMQ inbound processors, bounded MIME parsing, dedupe/quarantine/replay, account routing, and secure raw content policy.
7. Implement thread correlation and transactional workflow stop, update campaign behavior, and remove implicit contact resubscription for this inbound path.
8. Add connector health, account diagnostics/controls, metrics, alerts, load/chaos tests, deployment docs, and independent scoped workflow and broadcast canaries.
9. Run all unit/integration/release gate tests, including existing SES regression suites. Obtain separate operational go/no-go decisions before production account-backed sending; use the cutover and scoped controls in Section 12.7. Connector and IMAP job configuration are unchanged by that decision.

---

## 12. Implementation Progress, Validation, and Remaining Work

**Status:** P0 implementation evidence and release acceptance are tracked separately below. The checked implementation entries are point-in-time records, including behavior under the former rollout design. The approved target in Section 12.7 removes the three deployment-wide dispatch switches, not source opt-in or the final SMTP eligibility check. This is a blueprint decision; the runtime has not changed, and account-backed SMTP must never fall back to SES.

### 12.1 Completed foundation

- **Persistence and API contracts:** Added the initial EmailAccount, Agent, workflow callback metadata, Email attribution/RFC identifiers, and durable IMAP sync/receipt models in [`schema.prisma`](packages/db/prisma/schema.prisma), with migration [`20261203120000_cold_email_accounts_agents_imap/migration.sql`](packages/db/prisma/migrations/20261203120000_cold_email_accounts_agents_imap/migration.sql).
- **Project-scoped APIs:** Added authenticated project-scoped EmailAccount and Agent CRUD controllers in [`EmailAccounts.ts`](apps/api/src/controllers/EmailAccounts.ts) and [`Agents.ts`](apps/api/src/controllers/Agents.ts), mounted with the callback controller in [`app.ts`](apps/api/src/app.ts).
- **Credentials and callbacks:** Added AES-GCM credential persistence/projections and account validation in [`EmailAccountService.ts`](apps/api/src/services/EmailAccountService.ts); added token hashing, signed callback validation, idempotent terminal callback state, and SSRF-safe outbound Agent trigger foundation in [`AgentService.ts`](apps/api/src/services/AgentService.ts) and [`Callbacks.ts`](apps/api/src/controllers/Callbacks.ts).
- **CRM ownership:** Contact creation/upsert can resolve an external owner email only to a User with Membership in the same project in [`ContactService.ts`](apps/api/src/services/ContactService.ts) and [`Contacts.ts`](apps/api/src/controllers/Contacts.ts).
- **Fail-closed send routing:** [`email-processor.ts`](apps/api/src/jobs/email-processor.ts) refuses EmailAccount-attributed jobs until SMTP transport is implemented; it never silently falls back to SES.
- **Supporting changes:** Added bounded API schemas and contract tests in [`index.ts`](packages/shared/src/schemas/index.ts) and [`cold-email.test.ts`](packages/shared/src/schemas/__tests__/cold-email.test.ts); added EmailAccount/Agent API types in [`email-account.ts`](packages/types/src/api/email-account.ts) and [`agent.ts`](packages/types/src/api/agent.ts); documented encryption/environment keys in [`apps/api/.env.example`](apps/api/.env.example).
- **Build and tooling:** Added API-local `typescript`/`eslint` development dependencies in [`apps/api/package.json`](apps/api/package.json); added the missing `COLD` type description in [`templates/index.tsx`](apps/web/src/pages/templates/index.tsx); made the OpenAPI build use the committed spec if generated `openapi.local.json` is absent in [`openapi.ts`](apps/wiki/lib/openapi.ts).

### 12.2 Test-runner audit and remediation

- **Root cause confirmed:** Windows resolved the repository working directory and Vitest worker paths with different drive-letter casing (`c:` versus `C:`). Node ESM treats those file URLs as distinct module cache keys. The test worker therefore loaded a second `@vitest/runner` instance, separate from the one Vitest initialized, which caused `describe` to lack the active suite collector. This was verified by enabling Node ESM loader diagnostics and observing both URL spellings for the same on-disk runner.
- **Remediation:** Added [`run-vitest.mjs`](test/run-vitest.mjs), which resolves both the Vitest CLI file and current working directory through `realpathSync.native` before launching Node. Root test scripts in [`package.json`](package.json) now route through this launcher. Vitest, coverage, and UI versions are pinned together at `4.1.11` to avoid mixed package versions.
- **Project separation:** Added a database-free shared-test project, excluded those tests from the DB-backed Plunk project, and configured mock reset for the shared project in [`vitest.config.ts`](vitest.config.ts). Test-only initializers remain in [`test/setup.ts`](test/setup.ts).
- **Harness changes:** The 999-email billing fixture now uses one `createMany` operation in [`BillingLimitService.test.ts`](apps/api/src/services/__tests__/BillingLimitService.test.ts), rather than 999 serial factory inserts. The 10,000-contact segment benchmark mocks the event side-effect it is not measuring in [`pagination.perf.test.ts`](test/performance/pagination.perf.test.ts); dedicated event behavior remains tested elsewhere.

### 12.3 Verification results

**Latest checkpoint:** The frozen pnpm install and full monorepo build passed after the package-manager migration (10/10 Turbo tasks). Compose configuration validation passed. After subsequent runtime changes, the API type check and whitespace check passed; the database-free API, shared, and MCP run passed 301 tests before the callback proof suite was added. The latest focused rerun passed 21 tests across the [EmailAccount suite](apps/api/src/services/__tests__/EmailAccountService.test.ts), [callback proof suite](apps/api/src/services/__tests__/AgentCallbackProof.test.ts), and [shared schema suite](packages/shared/src/schemas/__tests__/cold-email.test.ts). These are not end-to-end transport results.

**Latest database-backed checkpoint:** After restarting the development PostgreSQL and Redis containers, the focused integration rerun passed **28/28**: six [IMAP lease, checkpoint, and receipt tests](apps/api/src/__tests__/integration/imap-leases.test.ts) and 22 [legacy delivery regressions](apps/api/src/__tests__/integration/delivery.test.ts). After guarding workflow transitions against concurrent cancellation, the lease/receipt, [workflow cancellation](apps/api/src/services/__tests__/WorkflowExecutionService.cancel.test.ts), and [workflow failure](apps/api/src/services/__tests__/WorkflowExecutionService.failedStep.test.ts) suites passed **24/24**. The API type check and whitespace check passed. The three new receipt tests exercise real database state and MIME parsing with a mocked IMAP fetch. They do not verify live IMAP, queue handoff, or final SMTP dispatch. The production image build and full database-backed suite remain unverified.

**Earlier foundation runs (historical, not current release evidence):**

- Prisma schema validation and Prisma Client generation: passed.
- TypeScript compile checks for API, shared, and types: passed.
- Wiki build using the committed OpenAPI fallback: passed.
- Full monorepo build: passed, 10/10 Turbo tasks.
- `git diff --check`: passed.
- Shared and MCP tests: passed, 286/286.
- First full DB-backed run: 1,752/1,756 passed. Failures were one billing fixture timeout, one 10k membership benchmark timeout, and two template throughput floors.
- The billing quota test passed when rerun independently after replacing 999 serial test-factory inserts with `createMany`.
- The 10k membership benchmark passed in 18.0 seconds when rerun independently after mocking `EventService.trackEvent`; that benchmark now measures membership batching rather than 10,000 sequential event writes. Event behavior remains covered by dedicated event tests.
- Two template rendering throughput assertions failed on this Windows host against the existing 50k and 5k renders/second floors. Functional template tests passed. The floors were not changed. Under the P0 release decision in Section 12.6, a designated-host rerun is deferred, not passed.
- A pagination run overlapped another run against the same worker database and hit foreign-key failures. Concurrent runs of this DB-backed project sharing a worker DB are invalid; authoritative reruns must be sequential.

### 12.4 Implemented since the initial foundation

- [x] **Workspace migration:** Pinned pnpm 10.10.0 in [`package.json`](package.json), migrated the [workspace](pnpm-workspace.yaml) and [lockfile](pnpm-lock.yaml), and updated [CI](.github/workflows/ci.yml), [MCP publishing](.github/workflows/npm-publish.yml), [Docker](Dockerfile), and [test database migrations](test/helpers/database.ts:85). Full image assembly is still unverified.
- [x] **Account credential lifecycle and probes:** The [project-scoped API](apps/api/src/controllers/EmailAccounts.ts:37) supports replacement and explicit revocation. Endpoint changes clear the old credential unless a replacement is supplied; credential/config changes invalidate the applicable probe and can invalidate IMAP leases. Account removal disables the account without deleting historical email attribution. [Probes](apps/api/src/services/EmailAccountService.ts:164) use TLS and operator-approved hosts; SMTP checks authentication without sending, and IMAP opens folders read-only without fetching messages. A passing SMTP probe does not establish From authorization.
- [x] **Internal SMTP dispatch:** The [claim and dispatch operations](apps/api/src/services/EmailService.ts:52) check existing eligibility state and daily capacity in a serializable claim, persist a stable RFC Message-ID, and record acceptance as sent rather than delivered. Ambiguous outcomes are held without blind resubmission. The [queue worker](apps/api/src/jobs/email-processor.ts:115) does not call this path and still rejects cold jobs rather than falling back to SES.
- [x] **IMAP discovery foundation:** [Bounded scanning](apps/api/src/services/EmailAccountService.ts:433) enumerates up to 500 UIDs per range using a fenced database lease. [Receipt persistence](apps/api/src/services/EmailAccountService.ts:492) deduplicates by mailbox epoch and UID, advances only past terminal receipts and confirmed gaps, and returns discoverable receipt IDs. No scheduler, persistent connector, or queue processor consumes this path yet.
- [x] **Callback authentication and validation:** The [callback route](apps/api/src/controllers/Callbacks.ts:11) is now **POST /callbacks/agents**, with the execution credential in the Authorization header, never in the URL. The [proof check](apps/api/src/services/AgentService.ts:92) signs the timestamp, a dot, and the exact request bytes. Successful HTML is sanitized before persistence; duplicate acknowledgments are distinguished from terminal conflicts. This supersedes earlier token-in-path examples. Acknowledgment does not imply that a workflow resumed.

- [x] **Internal IMAP receipt processing:** The [bounded UID fetch](apps/api/src/services/EmailAccountService.ts:368) checks the mailbox epoch and declared message size, then downloads at most 512 KiB plus one overflow byte. The [receipt handler](apps/api/src/services/EmailService.ts:54) sanitizes content, rejects attachments, and commits the receipt, inbound email, and activity in one fenced transaction. A correlated human reply [cancels only the matching active run and its pending or scheduled account-backed messages](apps/api/src/services/WorkflowExecutionService.ts:53). Automated and unmatched messages leave runs active, and inbound processing does not resubscribe contacts. Workflow completion and failure writes now preserve a cancellation that won the race. The receipt handler is not wired to a queue or live connector.

### 12.5 Remaining implementation TODOs and release gates

Execute in the order below. The focused test results in Section 12.3 establish a baseline, not a release pass. Two test runs overlap on the lease/receipt suite; do not add their totals together.

- [x] **1. Wire bounded IMAP reconciliation and receipt jobs.** Added opt-in, periodic account reconciliation and bounded receipt jobs in [`imap-reconcile-processor.ts`](apps/api/src/jobs/imap-reconcile-processor.ts) and [`inbound-email-processor.ts`](apps/api/src/jobs/inbound-email-processor.ts). Discovery commits before enqueue; later scans can recover pending receipts after failed queue writes. Jobs carry receipt IDs only, use deterministic identities and bounded backoff, and leave receipts pending on lease contention. The [project-scoped replay endpoint](apps/api/src/controllers/EmailAccounts.ts:58) audits accepted requests and makes eligible quarantined receipts rediscoverable without rewinding the checkpoint. The deployment switch is off by default and does not enable SMTP. API type checking passed; the [lease and receipt suite](apps/api/src/__tests__/integration/imap-leases.test.ts) and [legacy delivery suite](apps/api/src/__tests__/integration/delivery.test.ts) passed **30/30**. Failure injection mocked the enqueue error; live connector and real Redis outage acceptance remain release gates.
- [x] **2a. Implement and package the dedicated IMAP connector.** The [standalone connector](apps/api/src/jobs/imap-listener.ts) limits concurrent sessions and runs bounded IMAP IDLE slices with timed reconciliation and a polling fallback. It closes the socket and releases its folder lease before queueing reconciliation, then leaves a worker handoff window. The [opt-in Compose profile](docker-compose.yml) adds readiness, a memory cap, and a bounded shutdown period. It requires an image built from this source and inbound jobs enabled; it does not enable SMTP. API type checking and Compose validation passed. The [account unit suite](apps/api/src/services/__tests__/EmailAccountService.test.ts) and [lease integration suite](apps/api/src/__tests__/integration/imap-leases.test.ts) passed **26/26**: protocol behavior uses a fake IMAP client; repeated handoff checks use real PostgreSQL and Redis with a simulated observer.
- [x] **2b. Verify the production-image connector against live IMAP in a controlled environment.** The production image passed local startup, health checks, and graceful shutdown. Live TLS IMAP checks verified startup and recovery catch-up, repeated IDLE wakeups, polling without IDLE, and stale-generation rejection across processes. The eight-mailbox, two-replica capacity run passed its local thresholds. This closes controlled-environment acceptance, not production rollout. **Build foundation:** The [API](apps/api/package.json), [landing](apps/landing/package.json), [SMTP](apps/smtp/package.json), [web](apps/web/package.json), and [database](packages/db/package.json) manifests now explicitly declare their shared TypeScript configuration dependency. The [lockfile](pnpm-lock.yaml) was regenerated and API type checking passed.
  **Production image checkpoint — passed:** The [`Dockerfile`](Dockerfile:117) normalizes shell scripts from Windows checkouts before Linux executes them. The [web](apps/web/package.json:19) and [landing](apps/landing/package.json:16) workspaces now declare their shared-types dependency. The [shared package](packages/shared/package.json:16) now declares the database package as a runtime dependency; the [lockfile](pnpm-lock.yaml) was regenerated. The corrected Linux production image exported successfully. In the unmodified image, both dependency links resolved and the connector passed readiness, liveness, and graceful shutdown (exit code zero) against local PostgreSQL and Redis. The same resolution checks are now in the [image build](Dockerfile:283). After the build finished, all **48 focused connector, lease, and legacy delivery tests passed** with one test worker; the two cleanup timeouts from the overlapping run did not recur. This was a container lifecycle smoke test, not a live mailbox or replica failover test.

  **Controlled-mailbox checkpoint — passed:** The [live fixture](test/fixtures/imap/live-check.mjs) used production-image code, Dovecot over certificate-validated TLS, PostgreSQL, and Redis. It verified startup catch-up, three successive IDLE wakeups before the observation deadline, and catch-up after a forced lease expiry across independent processes. The old generation could not renew, release, or commit a scan. Five synthetic messages produced five inbound events. A separate live run used Dovecot without advertised IDLE and the production sweep handler at its 60-second cadence. A message appended just after an empty scan was processed in **60.265 seconds** without manual enqueue; the following scan left exactly one processed receipt and one inbound event. The [fixture instructions](test/fixtures/imap/README.md) cover both modes. No outbound transport was configured.

  **Initial deployment capacity baseline — passed:** The [load fixture](test/fixtures/imap/load-check.mjs) used eight independent TLS Dovecot mailboxes, two connector processes capped at eight sessions each, real PostgreSQL and Redis, and the 60-second sweep cadence. Acceptance limits were 90 seconds maximum per steady or post-replacement message, 180 seconds per burst message after abrupt replica loss, zero lost or duplicate inbound events, no pending receipts at drain, and graceful shutdown within 35 seconds. The recorded run processed **56 messages into 56 inbound events**. Steady-wave p95s were **32.513 s, 28.361 s, and 37.332 s**; the 24-message recovery burst reached **96.717 s p95 / 96.739 s max**; the wave after replacement reached **4.059 s max**. Sampled peaks were **10 queued/in-flight receipt jobs and 10 pending receipts**, with **24 deferred attempts** and **62 ms** graceful shutdown. This verifies the stated local baseline, not an availability SLO or a higher capacity limit. Provider connection limits, production DB pool sizing, and network partition/reconnect storms at the actual deployment target remain rollout checks.

- [x] **3a. Persist SMTP intent and classify abandoned claims without resending.** The [migration](packages/db/prisma/migrations/20261204120000_preserve_account_smtp_intent/migration.sql) preserves outbound transport intent when account attribution is removed. The [worker](apps/api/src/jobs/email-processor.ts:115) refuses SES fallback and classifies stale claims on replay without submitting them. The [internal SMTP boundary](apps/api/src/services/EmailAccountService.ts:251) records a single-use submission marker before contacting the provider, checks current membership and message/account consistency, and requires the authenticated username to match the From address. Username matching is not provider proof of sender authorization. Stale claims known not to have started fail; uncertain submissions remain held and count against capacity. API type checking and 51 focused tests passed, including lost attribution and both abandoned-claim states. The worker still does not submit account-backed mail.
- [x] **3b. Complete and verify the SMTP dispatch boundary.** In this historical implementation, the [worker](apps/api/src/jobs/email-processor.ts:115) used a default-off account SMTP route with no SES fallback. The [submission boundary](apps/api/src/services/EmailAccountService.ts:281) rechecks recipient suppression, account readiness and sender attestation, project and domain state, and source-specific eligibility before committing a single-use marker. Workflow submission requires a persisted UTC send-window interval; deriving that interval from the contact's timezone belongs to step 4. The committed marker is the race boundary: a reply that wins the run lock blocks submission; a later reply stops future touches without altering the in-flight outcome. Follow-ups reference the latest accepted message in the same run and account. Provider queue identifiers are recorded separately from RFC identifiers and recipient delivery.

  **Controls and recovery:** The [administrator endpoints](apps/api/src/controllers/EmailAccounts.ts:72) audit sender attestation, domain pause changes, and closing ambiguous submissions without resending. SMTP credentials changes or failed SMTP probes invalidate attestation. In the [dispatch claim](apps/api/src/services/EmailService.ts:159), a rolling 24-hour account or domain health check pauses scope at 20% non-acceptance with at least 20 counted outcomes. The denominator is accepted submissions, permanent SMTP rejections, and ambiguous or operator-closed unknown outcomes; temporary rejections are excluded. SMTP authentication failure pauses the affected account. These are SMTP submission signals, not downstream bounce or complaint rates. Definite temporary rejections retry after five minutes, within the persisted window where applicable, with at most three submissions. The [scheduled sweep](apps/api/src/jobs/scheduled-email-sweep-processor.ts:70) classifies up to 100 stale claims per pass. Uncertain submissions are held, never automatically retried; an operator can close one as unknown without asserting delivery.

  **Historical verification:** **57 focused tests passed**, including PostgreSQL-backed reply/submission races in both orderings, suppression and closed-window denial, operator closure, and legacy delivery. The [controlled SMTP fixture](test/fixtures/smtp/README.md) verified certificate-validated implicit TLS, acceptance without a delivery claim, duplicate-job handling, the retry limit on live 451 responses, and seeded account/domain health pauses. API type checking, Compose configuration validation, and whitespace checks passed. This controlled test does not certify provider-specific feedback feeds, recipient delivery, or staging acceptance for either source.
- [x] **4. Complete template-backed workflow cadence and run controls.** Implemented the [v1 template contract](packages/shared/src/schemas/index.ts:390), project-scoped save and runtime validation, sticky run-level sender identity distinct from CRM ownership, durable contact-local scheduling, thread headers, and project-scoped pause/resume/cancel. Section 9.3 records the implementation and the Step 5 handoff. No UI, Agent, or broadcast changes were made in this step.

  **Verification:** **45 tests passed across 5 suites in 71.46 seconds**, including seven [new cold-workflow tests](apps/api/src/__tests__/integration/cold-workflow.test.ts:78), the existing [IMAP and SMTP fence tests](apps/api/src/__tests__/integration/imap-leases.test.ts:222), and legacy workflow delay, event-wait, and email worker regressions. Two template-backed touches kept one sender and threaded the second message to the first accepted RFC Message-ID. A separate run processed a matching human reply after the follow-up was queued: the queued touch was cancelled with zero SMTP attempts and an unrelated run stayed active. Additional cases covered lost-enqueue recovery, contact-local DST and fallback, duplicate work, sticky account pause and run pause/resume, foreign-template and foreign-sender rejection, and HTTP credential/project isolation. Prisma client generation and validation, shared build, API type checking, and whitespace checks passed.

  **Historical reproduction only:** This Windows CMD recipe was used for the Step 4 focused run on the flag-based revision. It is not a recipe for the flagless candidate:

  ```cmd
  set "DATABASE_URL=postgresql://postgres:postgres@localhost:55432/plunk_step4_final"
  set "DIRECT_DATABASE_URL=postgresql://postgres:postgres@localhost:55432/plunk_step4_final"
  set "REDIS_URL=redis://localhost:56379"
  set "EMAIL_ACCOUNT_SMTP_DISPATCH_ENABLED=false"
  set "SMTP_FIXTURE_ENABLED=false"
  pnpm exec node --env-file=apps/api/.env.example test/run-vitest.mjs run --maxWorkers=1 --silent --reporter=dot cold-workflow imap-leases WorkflowExecutionService.waitResume.test WorkflowExecutionService.delay.test email-processor.test
  ```

  **Evidence limits:** The Step 4 flow used PostgreSQL, synthetic recipients, an in-process SMTP transport double, and a mocked IMAP fetch. Recovery was verified by dropping the queue handoff and reloading persisted state, not by restarting a deployed stack. Step 3b provides separate live local TLS evidence. Neither result certifies live provider delivery, production rollout readiness, or full release-gate coverage.
- [x] **5. Durable Agent continuation (implementation).** The [workflow integration](apps/api/src/__tests__/integration/cold-workflow.test.ts:293) covers persisted wait/trigger identity, durable continuation, replay, callback/timeout/fallback/cancellation conflicts, and recovery after lost enqueue. Acknowledgment is not continuation or SMTP acceptance. Agent HTTP is mocked.
- [x] **6. Opt-in broadcast rotation and JIT (implementation).** The [broadcast integration](apps/api/src/__tests__/integration/campaign-account-broadcast.test.ts:86) covers per-recipient attribution on existing Email rows, shared validated generation before fan-out, replay and lost handoff, scoped preflight/status/control, suppression/quota and activity-only replies. It uses a transport double, not a provider canary.
- [x] **7. Operations and deployment controls (historical implementation).** The [runbook](docs/operations/cold-email-p0.md:18) documents loopback probes and metrics, bounded admin diagnostics, the tentative reply objective, and the original canaries and rollback. The [historical dispatch gates](apps/api/src/app/account-rollout.ts:1) required literal true and defaulted off; replace their operational role with scoped controls in Section 12.7. Target sizing, outages, provider limits and reply objective acceptance remain open.
- [x] **8. Controlled release-test coverage and credential remediation (implementation).** The [historical handoff](docs/operations/cold-email-p0.md:57) records implicit TLS and STARTTLS, a separate downgrade probe, cancellation/replay, legacy SES mocks, database-level epoch reset, injected queue/fetch failure, and controlled Dovecot checks. The eight-mailbox/two-replica drill processed 56/56 events (steady/recovery/replacement maxima 58.509/70.608/1.217 s) on the **previous** validation image. The [Agent header migration](packages/db/prisma/migrations/20261210120000_protect_agent_headers/migration.sql) and [credential contract](docs/operations/cold-email-p0.md:59) bind encrypted custom headers to the exact endpoint and fail closed until legacy credentials are replaced or explicitly revoked. Wire UIDVALIDITY reset, real outages, and operator-managed credential migration/rotation are not covered by these results.
- [ ] **9. Pass the release gates before production use.** Run the final candidate's functional regression suite, verify the release image, and record staging transport, load, recovery, and reply-stop evidence plus separate workflow and broadcast canary approvals. Keep unapproved sources unconfigured for new work and explicitly hold or cancel any staged work as described in Section 12.7. The strict template throughput benchmark is deferred for P0 and is not a release blocker; see the decision in Section 12.6.

**Historical focused results confirmed from the local run logs:** Step 4: 45/45, 5 files, 71.46 s; step 5: 219/219, 16 files, 127.76 s; step 6: 160/160, 9 files, 156.56 s; step 7: 70/70, 5 files, 80.21 s. The corresponding temporary logs are `plunk-step4-final-vitest.log`, `plunk-step5-tests.log`, `plunk-step6-release.log`, and `plunk-step7-final.log`; these are overlapping historical selections, not additive and not part of the step 9 run. The historical IMAP result log confirms both fixture processes exited 0 and the 56-event count.

### 12.6 Step 9 local evidence ledger — latest fixture reproduction

**Scope and status:** Separate local checks on a Windows Ryzen host, not the designated CI/performance host. No release acceptance is claimed. Throughput confirmation exited **1** with **19 passed / 2 failed**: **42,692.89 renders/s** against the unchanged **>50,000** floor and **3,622.28 renders/s** against the unchanged **>5,000** floor. Functional template checks passed **62 tests**, exit **0**. No floor was changed. The full suite was **not rerun** after the narrow IMAP runtime fixes; earlier evidence above remains historical and is preserved as such.

**IMAP wire recovery fixture:** [`run-recovery.ps1`](test/fixtures/imap/run-recovery.ps1:44) ran with image `plunk-local:step9-wire`, exited **0**, and reported **70 checks**. Its separate `LiveCheck` run reported **15 explicit assertions**. With actual TLS Dovecot, UIDVALIDITY changed **1797136033 → 1797136035** and checkpoint state progressed **2 → 0 → 3**. The stale generation and old epoch were fenced. The real Redis process was stopped after commit but before handoff; the producer observed `ECONNREFUSED` and was removed. Starting a new Redis process and performing fresh reconciliation recovered the same three IDs. The fixture verified four exact inbound effects. This is local fixture evidence, not target-environment outage acceptance.

**Historical SMTP source canaries (flag-based revision):** [`run-source-canaries.ps1`](test/fixtures/smtp/run-source-canaries.ps1) exited **0**; **34 migrations** applied and four total real TLS SMTP `DATA` transactions occurred. The two initial broadcast submissions were accepted, with **zero deliveries** and **zero duplicates** asserted. One signed replay and one conflict were exercised, along with suppression and deleted-job recovery. Separate flag-based rollback positive controls passed. The workflow scenario recorded a first touch, then a threaded IMAP reply blocked the second touch with **zero SMTP attempts**. Local workflow and broadcast reply samples were **219 ms** and **237 ms**, respectively; these are samples, not evidence of the **24-hour sustained reply-stop SLO**. Agent and SES boundaries were stubbed. These fixture canaries are not provider delivery evidence, acceptance for the flagless candidate, or operator approval.

**Historical reproduction pointers:** The [IMAP fixture README](test/fixtures/imap/README.md) and [SMTP fixture README](test/fixtures/smtp/README.md) describe fixture setup; the entry points above refer to the revisions used for those checks. Use Section 12.7 for the replacement canary procedure.

**Manual strict benchmark entry point (implemented, not dispatched):** In GitHub Actions, select [Strict template release benchmark](.github/workflows/strict-template-benchmark.yml:1) → **Run workflow**. The workflow must be present on the default branch for manual dispatch; select a trusted workflow ref and supply `runner_label` (the designated Linux runner's assigned label, with Bash and `lscpu` available) and `candidate_sha` (the full 40-character SHA of a trusted candidate containing this benchmark path). The job checks out that exact SHA and runs `pnpm test:run --config test/performance/vitest.template.config.mts --reporter verbose` via the [isolated config](test/performance/vitest.template.config.mts:1), with `PLUNK_STRICT_TEMPLATE_BENCHMARK=1` even when `CI=true`. No database setup or sending services are loaded. The run summary and `strict-template-benchmark-<run_id>-<run_attempt>` artifact record measured rates, effective floors, and outcome; the artifact also records candidate/workflow SHAs and runtime/runner metadata. If setup fails before measurement, expect failure status without rates. The Actions job conclusion is authoritative, including artifact upload failures. Normal push/PR CI is unchanged.

**Local switch validation (not designated-host evidence):** Windows 11 Pro, AMD Ryzen 7 4800HS, Node 24.22.1, pnpm 10.10.0, Vitest 4.1.11. With `CI=true` and the switch unset, all **8 passed**, exit **0**: minimal **47374.00220876548** against **>8333.333333333334**, realistic **4139.830560047041** against **>833.3333333333334** renders/s. With `CI=true` and the switch set to `1`, **6 passed / 2 failed**, exit **1**: minimal **43712.77037987708** against **>50000**, realistic **3791.6501872070407** against **>5000** renders/s. Both throughput failures propagated; the other assertions passed. The [focused functional template suite](packages/shared/src/__tests__/template.test.ts) passed **62/62**, exit **0**. Actionlint v1.7.12 passed on the new workflow (without optional ShellCheck/Pyflakes). No remote workflow, artifact upload, full suite, or staging test was run as part of this change.

**P0 release decision — strict benchmark deferred, not passed.** The strict floors remain **>50,000** and **>5,000** renders/s. The measured misses above remain on record; they do not establish production sending capacity or isolate the effect of local CPU or memory pressure. No dedicated performance runner is planned for P0, and shared GitHub runners do not guarantee a consistent hardware baseline. Keep the manual workflow and its thresholds unchanged for future use. A designated runner label and exact candidate SHA are needed only if the strict benchmark is run later, not to close P0.

**Still open for P0:** Run the functional regression suite on the final candidate and verify the exact release image in the intended staging topology. Record target load, database pool utilization, network/outage recovery, provider authentication and send-as, connection limits, and controlled delivery evidence. Complete target credential migration and rotation, obtain approval for holding ambiguous SMTP submissions without automatic resend, verify the sustained reply-stop SLO, and record workflow and broadcast canary approvals separately. Earlier local image and fixture results remain historical evidence, not staging acceptance.

**Release decision: NOT ACCEPTED.** Step 9 remains unchecked. Flag removal is not release approval. No runtime edits or production deployment were made.

### 12.7 Approved dispatch flag removal — implementation handoff

#### Target behavior and scope

- Retire the deployment-wide shared SMTP, workflow, and campaign dispatch settings defined in [`account-rollout.ts`](apps/api/src/app/account-rollout.ts:1) (the three account dispatch environment keys). Do not add replacement switches, interpret stale values as authorization or rollback controls, or bypass scoped eligibility.
- A project explicitly configures a cold workflow or opts a marketing campaign into account-based broadcast. The corresponding account-backed path is then available without deployment flags. Configuration alone does not enroll contacts, start a run, schedule a campaign, or send. Keep the existing workflow trigger/enrollment and campaign send/schedule actions, validated source intent, and all readiness checks. Do not migrate, reclassify, or backfill legacy workflows, campaigns, or emails into SMTP. Existing legacy paths retain SES behavior; invalid or blocked account-backed intent fails closed and never falls back to SES.
- Preserve project disablement, run and campaign pause/resume/cancel, account and domain readiness/pauses, current project Membership and sender authorization/attestation, SMTP probes, suppression, sticky workflow sender, contact-local window and scheduling, validated content/snapshots and generation, quota and health limits, and reply-stop for the correlated workflow only. Keep campaign replies activity-only. Preserve durable deduplication, quota claims, the final locked submission marker, bounded definite retries, and operator-managed ambiguous SMTP holds. Pause or cancel winning the final fence prevents submission; neither rewinds a submission already in flight or claims recipient delivery.
- Connector/IMAP job configuration, credentials and their lifecycle, Agent settings, and unrelated environment values are out of scope. Keep existing behavior for each, including inbound-only fixture isolation. No transport, schema, or legacy data migration is implied by removing the flags.

#### Upgrade and backlog: mandatory before starting the candidate

1. While the old revision still controls dispatch, quiesce affected account-backed processing and new workflow enrollment/campaign send requests for the cutover. Before any new API process, queue consumer, or recovery sweep can run, inventory by project and source: active/waiting cold runs and continuation/generation work, scheduled/sending account broadcasts and fan-out, durable account SMTP emails (including delayed/retry work and missing queue handoffs), and in-flight or ambiguous claims. Reconcile DB state with the queue; neither a missing job nor a missing disabled reason proves that work was never held. Include cases where the worker simply returned while an environment flag was off.
2. Require a recorded disposition for staged work: explicitly approve it for controlled release after the relevant go decision, retain it on a persisted scoped pause, or cancel it through existing controls. Before cutover, place all previously flag-held or unreviewed executable work behind an existing durable scoped control, preferably the owning run or campaign pause; do not rely on deleting jobs, clearing old reason codes, setting old keys to false, or postponing a due time. If the work cannot be safely scoped and fenced, keep the candidate stopped for the affected deployment and resolve the inventory first. Record original status, reason, timing, and approval/disposition. Do not reset submission markers, replay uncertain claims, revive cancelled or failed rows, or treat a backlog inventory as permission to resend.
3. Start the candidate only after verifying that the held scopes remain blocked at both recovery and submission. Keep held work paused across restarts and scheduler ticks. After approval and review of current suppression, readiness, timing and capacity, resume only the approved scope using its normal control path; cancel stale or unwanted work. Let existing scheduling and recovery select eligible work, not a blanket re-enqueue. A failed verification is a no-go; keep durable holds in place while remediating or reverting the image.

#### Implementation surfaces for the separate subtask

| Surface | Required change and invariant |
| --- | --- |
| Rollout and deployment | Remove the helper in [`account-rollout.ts`](apps/api/src/app/account-rollout.ts:1) after its consumers are migrated, and remove only the three dispatch keys from active deployment wiring in [`docker-compose.yml`](docker-compose.yml:161) and any matched templates. Stale keys in an existing deployment must have no effect. |
| Workflow and broadcast orchestration | In [`ColdWorkflowService.ts`](apps/api/src/services/ColdWorkflowService.ts:245), remove flag-only deferral from cadence and continuation and flag-only gating from persisted email handoff. In [`CampaignService.ts`](apps/api/src/services/CampaignService.ts:137), remove flag checks from preflight/status and fan-out/generation progression. Keep existing source config, explicit start actions, scoped state checks, and durable recovery. |
| Queue, recovery, claim, submission | In [`email-processor.ts`](apps/api/src/jobs/email-processor.ts:121) and [`scheduled-email-sweep-processor.ts`](apps/api/src/jobs/scheduled-email-sweep-processor.ts:48), stop using flags to choose candidate work; keep the ownership split between generic scheduled work, cold cadence and campaign recovery, and keep abandoned-claim classification separate from sending. In [`EmailService.ts`](apps/api/src/services/EmailService.ts:240) and [`EmailAccountService.ts`](apps/api/src/services/EmailAccountService.ts:399), remove only flag-derived branches, including the special safe pre-marker deferral for a flag denial. Keep serializable claim, row locks, source/intent validation, the marker and real blocker handling. Do not clear historical reasons as a way to release work. |
| Diagnostics and docs | In [`MailboxDiagnosticsService.ts`](apps/api/src/services/MailboxDiagnosticsService.ts:38), remove obsolete cadence/workflow-SMTP/broadcast-SMTP flag fields but retain IMAP job diagnostics. Remove the obsolete deployment-derived broadcast dispatch field from status/preflight; report scoped readiness and real blocker reasons rather than synthesizing a global true. Verify controller, response schema, OpenAPI and client consumers for these projections and update matched contracts and tests. Update current operator instructions in [`cold-email-p0.md`](docs/operations/cold-email-p0.md) and [`email-setup.mdx`](apps/wiki/content/docs/self-hosting/email-setup.mdx:191), preserving unrelated content and labeling historical evidence. |
| Fixtures | Replace flag toggles and flag-based rollback assertions in [`source-canaries.mjs`](test/fixtures/smtp/source-canaries.mjs:28), [`run-source-canaries.ps1`](test/fixtures/smtp/run-source-canaries.ps1:68), and the [SMTP fixture README](test/fixtures/smtp/README.md) with scoped controls. In the IMAP-only [`recovery-check.mjs`](test/fixtures/imap/recovery-check.mjs:69) and [`run-recovery.ps1`](test/fixtures/imap/run-recovery.ps1:74), remove only retired outbound flag assumptions; keep outbound work unconfigured and retain existing IMAP and Agent settings. |

#### Acceptance tests and operational release checks

1. **Scope and compatibility:** With all three keys absent, an explicitly started, ready cold workflow and explicitly scheduled/sent, ready account broadcast each reach SMTP independently. Repeat representative cases with stale false/true settings and assert identical decisions. A saved but not started source creates no enrollment or send. Existing legacy workflow and campaign deliveries still use SES, and missing account attribution or invalid account-backed intent produces zero SES calls. Update the [workflow integration](apps/api/src/__tests__/integration/cold-workflow.test.ts), [broadcast integration](apps/api/src/__tests__/integration/campaign-account-broadcast.test.ts), and [legacy delivery suite](apps/api/src/__tests__/integration/delivery.test.ts).
2. **Safety and concurrency:** Replace the flag matrix and last-moment toggle cases with scoped denials, including pause/cancel after enqueue and a scoped control winning at the final fence. Assert no submission marker or transport call for denied work, no cross-scope effects, proper resume for only eligible work, and no revival after cancel. Cover suppression, project/account/domain state, cross-project or revoked Membership, invalid sender attestation/readiness, closed or future window, unavailable quota, invalid snapshot, and correlated reply-stop. Test both reply/submission race orderings and broadcast activity-only replies. Verify duplicate jobs, retry bounds, lost handoff, and ambiguous/stale claims without duplicate SMTP attempts or SES fallback. Retain the coverage in the [mailbox operations integration](apps/api/src/__tests__/integration/mailbox-operations.test.ts), [IMAP lease/SMTP fence integration](apps/api/src/__tests__/integration/imap-leases.test.ts), and [account service suite](apps/api/src/services/__tests__/EmailAccountService.test.ts). Assert preflight and diagnostics reflect real scoped readiness or denials and keep inbound configuration visible without retired fields.
3. **Upgrade rehearsal:** Seed prior-revision cold runs, broadcasts and pending SMTP emails held solely by flags, including rows without a disabled reason, existing delayed jobs and rows missing enqueue. Seed a cancelled row, an ambiguous marked submission and unaffected legacy work. Apply the pre-upgrade review and persisted holds before starting the candidate. Run normal consumers, recovery sweeps and a restart; assert zero automatic continuations, fan-out, SMTP attempts or fallback for held scopes. Resume one approved scope and show it alone can progress when eligible; cancelled and ambiguous rows remain non-sendable and legacy delivery is unchanged. Verify cutover is blocked if inventory or required holds cannot be confirmed.
4. **Independent staging and rollback:** On the exact release image and intended staging topology, validate a controlled workflow run and a separate controlled account broadcast using explicitly configured scopes and test recipients. Record transport acceptance separately from delivery, reply-stop evidence, and the release checks in Sections 12.5–12.6. For each source independently, prove scoped pause blocks queued/recovered work, explicit resume advances only still-eligible work, and cancel prevents further submits; confirm the other source and legacy traffic are unaffected. If a canary fails, stop new starts in that scope, pause the affected run/campaign or apply the existing account/domain/project containment where warranted, cancel unwanted work, and reconcile in-flight/ambiguous submissions without resend. Do not use environment toggles for rollback. Record separate workflow and broadcast go/no-go decisions; neither approval releases unreviewed backlog or approves the other source.

**Handoff order:** Implement flag removal and contract cleanup; update deployment guidance and scoped fixture procedures; write the regression and upgrade cases above; pass the tests and record independent staging evidence before requesting operational go/no-go. This document update does not execute any of those steps or change production state.

#### Verified local implementation evidence

- The three dispatch settings were removed from active runtime and deployment wiring. PostgreSQL/Redis regression run: **7 files, 133 tests passed**. Both sources were exercised with the retired settings absent, false and true; the run also covered legacy SES routing, no SES fallback for invalid account intent, and persisted controls winning before the marker. API TypeScript and Compose validation passed.
- The [cutover runbook](docs/operations/cold-email-p0.md) and [read-only inventory](docs/operations/account-dispatch-cutover.sql) were exercised in an [isolated upgrade rehearsal](apps/api/src/__tests__/integration/cold-workflow.test.ts:102). It seeded the persisted shapes left by the prior workers (not a prior-image deployment), including missing queue handoffs, rows without denial reasons, an existing delayed SMTP job, and cancelled and ambiguous rows. The check reported a no-go until scoped holds were recorded. Candidate workflow, campaign and email consumers and the recovery sweep did not advance held work across worker recreation. Explicitly resuming one approved run produced one mocked SMTP submission; held, cancelled and ambiguous rows were not submitted and a legacy send still used the mocked SES boundary.
- The [SMTP source fixture](test/fixtures/smtp/run-source-canaries.ps1) and [IMAP recovery fixture](test/fixtures/imap/run-recovery.ps1) exited **0** on disposable local image `sha256:541b96f568663726926cdb67896d669951ba7f7983797648dc17e3cffb313dba` (local fixture base with newly compiled API, not the release image). SMTP recorded **4** synthetic TLS DATA transactions, **0** paused-scope or post-reply-stop submissions, **0** asserted deliveries, and **2** legacy calls to the stubbed SES boundary. The local workflow and broadcast reply samples were **345 ms** and **457 ms**. Inbound recovery reported **67 assertions**, recovered **3** durable receipts after Redis interruption, and verified **4** unique inbound emails and matching events.

**Still open:** exact-release-image regression and intended staging topology, controlled provider delivery and independent workflow/broadcast approvals, and the release checks in Sections 12.5–12.6. No production deployment or release acceptance.
