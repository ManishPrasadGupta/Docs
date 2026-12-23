# Asset Refresh

Asset Refresh selects config items (CIs) that are due for replacement, copies them into a refresh
campaign (`bluadmin.asset_refresh`), notifies each asset's owner, and then chases a response with
reminders until the owner accepts, declines, or snoozes — or until governance limits apply a default
action.

This document describes the logic as implemented in the code today. Where code and comments disagree,
the code is described, and the gap is listed under [Known gaps](#known-gaps-and-risks).

---

## 1. End-to-end workflow

```mermaid
flowchart TD
    A[Client: POST /cmdb/api/assetrefresh<br/>criteria payload] --> B[resolveAuthorizedPayload<br/>validate + resolve company + c2c check]
    A2[Client: POST /cmdb/api/assetrefresh/bulk/:ids] --> B2[fetchAuthorizedBulkRows<br/>load CIs + same-company + c2c check]
    A3[Client: POST /cmdb/api/assetrefresh/preview] --> B

    B -->|preview| P[Build WHERE, SELECT config_items,<br/>dedup, return Match/Excluded list<br/>NO writes]
    B -->|create| C[generateNextCycleId CYCnnnnnnnnnn]
    C --> D[INSERT audit row status=PENDING]
    D --> E[201 QUEUED returned to client]
    D -.setImmediate.-> F[processAssetRefresh<br/>audit=PROCESSING]
    F --> G[SELECT * FROM config_items WHERE ...]
    G --> H[deduplicateCiIds]
    H --> I[transformToAssetRefresh<br/>status Draft/Draft]
    I --> J[insertBatches 5000/batch<br/>jsonb_to_recordset]
    J --> K[audit = COMPLETED / PARTIAL_SUCCESS / FAILED]

    B2 --> C2[generateNextCycleId] --> D2[INSERT audit status=PROCESSING, BULK_API]
    D2 --> H2[deduplicateCiIds] --> I2[transform + insertBatches] --> K2[update audit + respond synchronously]

    J --> T[(AFTER INSERT trigger<br/>trg_notify_asset_refresh_insert)]
    I2 --> T
    T -->|pg_notify ci-notification-channel<br/>only if xsm_owner_id NOT NULL| L[notificationListener.js<br/>operation=asset_refresh_insert]
    L -->|HAM_NOTIFICATION_ENABLER=TRUE| M[manageNotifications Refresh_Initiated<br/>→ Kafka notification topic]
    M --> N[UPDATE asset_refresh<br/>Pending User Response / Notification Sent<br/>notification_sent_timestamp=now, reminder_count=0]

    N --> S[Scheduler: POST /assetrefresh/scheduler/process]
    S --> R[processAssetRefreshReminders<br/>snooze expiry → classify → default actions → reminders]
```

The feature has four stages:

| Stage | Trigger | Code |
|---|---|---|
| 1. Selection (criteria) | `POST /cmdb/api/assetrefresh` (async) or `/preview` (read-only) | [routes/api/assetrefresh.js](../routes/api/assetrefresh.js), [shared/helper/assetRefresh/](../shared/helper/assetRefresh/) |
| 1b. Selection (explicit CIs) | `POST /cmdb/api/assetrefresh/bulk/:id` (sync) | same |
| 2. Initial notification | DB trigger → `pg_notify` → listener | [cmdb_ddl_28_3.sql](../resources/db/changelog/ddl/cmdb_ddl_28_3.sql), [config/notificationListener.js](../config/notificationListener.js), `manageNotifications` in [config/functions.js](../config/functions.js) |
| 3. Reminders and governance | `POST /cmdb/api/assetrefresh/scheduler/process` | `processAssetRefreshReminders` in [config/functions.js](../config/functions.js) |
| 4. User response | Outside this service (UI writes consent fields) | — consumed by stage 3 |

---

## 2. Components

| File | Responsibility |
|---|---|
| [routes/api/assetrefresh.js](../routes/api/assetrefresh.js) | Five endpoints; orchestrates the helpers below. |
| [assetRefreshAuthorization.js](../shared/helper/assetRefresh/assetRefreshAuthorization.js) | Body validation, payload-format detection, company resolution, c2c tenancy check, bulk CI loading, actor name. |
| [legacyFilterBuilder.js](../shared/helper/assetRefresh/legacyFilterBuilder.js) | Legacy filter format → normalized object → parameterized `WHERE`. Dynamic month tokens. |
| [criteriaTreeBuilder.js](../shared/helper/assetRefresh/criteriaTreeBuilder.js) | New `xsmCriteriaJson` recursive tree → parameterized `WHERE`. Picks the right builder per payload. |
| [attributeFilters.js](../shared/helper/assetRefresh/attributeFilters.js) | Legacy filters on dynamic CI attributes (`attribute_master` / `ci_attribute_mapping`) → `ci_id IN (...)`. |
| [assetRefreshFields.js](../shared/helper/assetRefresh/assetRefreshFields.js) | Allow-list of filter keys → `config_items` columns; `toInt`. |
| [assetRefreshDates.js](../shared/helper/assetRefresh/assetRefreshDates.js) | Timezone resolution, date parsing, epoch conversion, month tokens. |
| [assetRefreshTransform.js](../shared/helper/assetRefresh/assetRefreshTransform.js) | `config_items` row → `asset_refresh` record. |
| [assetRefreshProcessor.js](../shared/helper/assetRefresh/assetRefreshProcessor.js) | Cycle ID, dedup, batch insert, audit updates, async processor. |
| [config/queries/assetRefreshQueries.js](../config/queries/assetRefreshQueries.js) | All static SQL for the feature (re-exported through `queryStaging`). |
| [config/functions.js](../config/functions.js) | Reminder scheduler, consent counters, snooze expiry, default actions, `Refresh_Initiated` status update. |
| [config/notificationListener.js](../config/notificationListener.js) | LISTEN on `ci-notification-channel`; maps `asset_refresh_insert` → `Refresh_Initiated`. |

---

## 3. API reference

All routes are mounted at `/cmdb/api/assetrefresh` ([app.js:393](../app.js#L393)) behind the global
`SEC_MIDDLEWARE` (JWT + `permissionmatrix`). Most also add `AUTHZ_MIDDLEWARE`.

| Method & path | `AUTHZ_MIDDLEWARE` | Sync? | Writes | Success response |
|---|---|---|---|---|
| `POST /` | yes | async (`setImmediate`) | audit row + `asset_refresh` rows | `201` bare array `[{request_id, cycle_id, status: "QUEUED"}]` (`flag: true`) |
| `POST /preview` | **no** | sync | none | `200` `{summary: {totalEvaluated, matchingAssets, excluded}, assets: [...]}` |
| `GET /attributes` | yes | sync | none | `200` distinct `{attribute_name, value}` pairs |
| `POST /bulk/:id` | yes | sync | audit row + `asset_refresh` rows | `201` `{ci_ids, records_created, duplicates_skipped}` |
| `POST /scheduler/process` | yes | sync | updates `asset_refresh` | `200` scheduler summary (see §7) |

### Error responses

| Condition | Status | Message |
|---|---|---|
| Body missing / not an object | 400 | `INVALID_REQUEST_BODY` |
| No `company_name` filter | 400 | `Company name filter is required` |
| Company name blank | 400 | `Company name cannot be empty` |
| Company not resolvable | 400 | `Company not found` |
| Caller not in `c2c` for that company | 400 | `UNAUTHORIZED_COMPANY_ID` |
| Invalid field/operator/date/value (WHERE build throws) | 400 | `BAD_REQUEST` |
| Foundation company lookup fails | 500 | `INTERNAL_SERVER_ERROR` |
| Bulk: missing / no valid ids | 400 | `MISSING_CI_IDS` / `INVALID_CI_IDS` |
| Bulk: no CIs found | 400 | `CI_NOT_FOUND` |
| Bulk: CIs span companies | 400 | `SELECT_COMMON_COMPANY` |
| Bulk: every CI already in a refresh | 400 | `CI_ALREADY_IN_ACTIVE_REFRESH` + `data[0].duplicate_ci_ids` |
| Bulk: every batch failed | 500 | `BATCH_INSERT_FAILED` |
| Scheduler throws | 400 | `BAD_REQUEST` |

---

## 4. Stage 1 — selecting assets

### 4.1 Request context

For `POST /` and `/preview`:

- **Timezone** — `resolveRequestTimeZone(jwt)`: `jwt.time_zone` if `Intl` accepts it, else `Asia/Kolkata`.
- **Date format** — `jwt.date_format`, else `dd-MM-yyyy HH:mm:ss`. Passed through but not used by the parser
  (see [Known gaps](#known-gaps-and-risks)).
- **Actor** — `getActorName(jwt)`: first non-null of `createdByName`, `createdby`, `created_by`, `full_name`,
  `user_name`, `user_id`; otherwise `"system"`.

### 4.2 Payload format detection

`resolveAuthorizedPayload` first loads `config_items` column types (`refreshColumnTypes`), then branches:

```text
body is { logic: string, filters: [...] }  → criteria-tree path (new UI, xsmCriteriaJson)
anything else                              → legacy path
   body is an array                        → treated as { filters: body }
```

### 4.3 Criteria-tree path (new format)

Example:

```json
{
  "logic": "and",
  "filters": [
    { "field": "company_name", "operator": "equals", "value": { "id": 101, "label": "<COMPANY_NAME>" } },
    { "field": "warranty_expiration_date", "operator": "between", "valueType": "date",
      "value": ["2026-01-01", "2026-03-31"] },
    { "logic": "or", "filters": [
        { "field": "status_name", "operator": "is any of", "value": ["Deployed", "In Stock"] },
        { "field": "location_name", "operator": "is empty" }
    ]}
  ]
}
```

Steps (`resolveAuthorizedCriteriaTreePayload`):

1. **Find company** — depth-first search for a leaf whose `field` is `company_name`/`companyname`.
   Missing → 400.
2. **Company ID** — taken from the leaf's `value.id` (or the bare value). It is **trusted as-is**; no
   Foundation lookup on this path.
3. **Tenancy** — if `req.c2c_check`, the ID must appear in `jwt.c2c` (or `company_id` when `c2c` is empty).
   Role 69 has `c2c_check = false` and skips this.
4. **Strip** the `company_name` leaf(s); prune groups left empty.
5. **Dry-run** `buildWhereClauseFromCriteriaTree` to validate; any throw → 400.
6. Payload becomes `{ companyId, criteriaTree }`.

SQL generation (`buildWhereClauseFromCriteriaTree`):

- Always starts with `company_id = $1`.
- Groups are joined with their `logic` (`and` default). Nested groups are parenthesized; a top-level `or`
  is wrapped so it cannot escape the `company_id AND`.
- **Column check** — `field` lower-cased, must match `^[a-z][a-z0-9_]*$` and exist in
  `information_schema.columns` for `bluadmin.config_items`. So any real column is filterable on this path,
  not only the legacy allow-list.
- **Values** — primitive, `{id, label}` (→ `id`), or arrays of either. All values are bound as `$n`.

Operator mapping:

| UI operator(s) | Internal | SQL (non-date) |
|---|---|---|
| `=`, `equals` | `eq` | `col = $n` (array → `IN`); `LOWER()=LOWER()` when `isCaseSensitive: false` on a text column |
| `!=`, `<>`, `not equals` | `neq` | `col <> $n` (case-insensitive variant as above) |
| `>`, `>=`, `<`, `<=` and word forms | `gt`/`gte`/`lt`/`lte` | `col > $n` … |
| `contains` / `starts with` / `ends with` | | `col ILIKE '%v%'` / `'v%'` / `'%v'` |
| `is any of`, `in` | `in` | `col IN (...)`; empty list → `1 = 0` |
| `is none of`, `not in` | `notIn` | `col NOT IN (...)`; empty list → `1 = 1` |
| `between` | `between` | `col BETWEEN $a AND $b` (exactly two values) |
| `is empty` / `is not empty` | | text: `(col IS NULL OR col = '')`; other: `col IS NULL` (and negations) |

**Date leaves** (`valueType: "date"`). Each value resolves to either an exact epoch (number, or a digit
string — 13+ digits treated as milliseconds and divided by 1000) or a whole-day range
`[startOfDay, endOfDay]` in the request timezone. Accepted strings: `DD-MM-YYYY`, `YYYY-MM-DD` (time part
ignored), or an ISO instant with offset (converted to the user's timezone first, so a UI picker's
`…T18:30:00.000Z` lands on the intended local day).

| Operator | Uses |
|---|---|
| `eq` / `in` | `col BETWEEN dayStart AND dayEnd` per value, ORed |
| `neq` / `notIn` | `col NOT BETWEEN …`, ANDed |
| `gt`, `lte` | end-of-day edge |
| `gte`, `lt` | start-of-day edge |
| `between` | start of first value → end of second value |

This edge choice means a boundary date is never partially included.

### 4.4 Legacy path

Accepted shapes, all normalized by `normalizePayload` to `{ companyId, filters: {...} }`:

```jsonc
// A. flat object (no "filters" wrapper — every key except companyId is a filter)
{ "company_name": "<COMPANY_NAME>", "status": "Deployed", "warrantyexpiration": "<nextmonth>" }

// B. explicit filters object with operators and OR blocks
{ "filters": {
    "company_name": "<COMPANY_NAME>",
    "warranty_expiration_date": { "gte": "01-01-2026", "lte": "31-03-2026" },
    "or": [ { "location": "Pune" }, { "location": "Noida" } ]
} }

// C. array of entries (bare array or under "filters")
[ { "keys": "company_name", "operator": "=", "values": "<COMPANY_NAME>" },
  { "keys": "status", "operator": "in", "values": ["Deployed"], "join": "or" },
  { "keys": "location", "operator": "=", "values": "Pune" } ]
```

**Array conversion** (`convertFilterEntriesToObject`): entries accumulate into a group; an entry with
`join: "or"` closes the group. Each group is merged into one AND object (repeat keys merge their operators,
e.g. `>=` and `<=` into `{gte, lte}`); multiple groups become `{ or: [...] }`. The result is an
**OR of ANDs** — there is no `(A OR B) AND C` grouping in this format. `join` defaults to `and`; any value
other than `and`/`or`/empty throws.

**Pipeline** (`resolveAuthorizedPayload`):

1. `normalizePayload`.
2. `resolveDynamicCriteriaFilters` — for warranty date fields only, replaces month tokens, evaluated at
   request time in the request timezone:

   | Token (case/space/`<>` insensitive) | Plain value becomes | Inside an operator becomes |
   |---|---|---|
   | `currentmonth`, `thismonth` | `between [start, end]` of this month | end-of-month epoch |
   | `currentmonth+N` | that month's range | end of that month |
   | `nextmonth` | next month's range | end of next month |
   | `nextmonth+N` | range of month `1+N` ahead | end of that month |

3. **Company** — `extractCompanyName` looks for `company_name`/`companyname`/`companyName` at the top
   level, then inside each `or` block. The name is matched case-insensitively against the Foundation
   company list (`getCompanyList` with the caller's `x-user-payload`); the match's `id` becomes
   `companyId`. Then the c2c check as in §4.3.
4. **Attribute filters** (`resolveAttributeCriteriaFilters`) — any key that is not `or` and does not map to
   a known column is treated as a dynamic attribute name. For each one it runs:

   ```sql
   SELECT DISTINCT cam.ci_id
   FROM bluadmin.ci_attribute_mapping cam
   JOIN bluadmin.attribute_master am ON am.attribute_id = cam.attr_id
   WHERE am.attribute_name = $1 AND cam.value <op> $2
   ```

   Results for multiple attributes in the same object are **intersected**, the attribute keys are removed,
   and `ci_id: { in: [...] }` is added (intersected with any existing `ci_id` filter). Applied to the top
   level and to each `or` block separately. Values are compared as text.
5. Dry-run `buildWhereClause`; any throw → 400.

**Column resolution** (`resolveFilterColumn`) uses the allow-list in
[assetRefreshFields.js](../shared/helper/assetRefresh/assetRefreshFields.js) (e.g. `status` → `status_name`,
`location` → `location_name`, `warrantyexpiration` → `warranty_expiration_date`) and also accepts the
target column names directly. In `buildWhereClause`, unknown keys are **logged and ignored**, not rejected.

**Legacy operators**: `eq neq gt gte lt lte like ilike notLike notILike regex iregex notRegex notIRegex in
nin between notBetween isNull isNotNull`. `in []` → `1 = 0`; `nin []` → no condition. `between` with
numeric start > end throws. Only `warantyexpiration`, `warrantyexpiration` and `warranty_expiration_date`
keys get date handling: a plain non-epoch date becomes a whole-day `BETWEEN`; inside operators each value
becomes its start-of-day epoch.

### 4.5 Preview (`POST /preview`)

Same validation as create, then `SELECT * FROM bluadmin.config_items <WHERE>` and `deduplicateCiIds`.
Every row is returned as `Match`, or `Excluded` with reason `"Already in an active refresh campaign"`.
Nothing is written.

### 4.6 Create (`POST /`) — asynchronous

1. Validate (as above).
2. `generateNextCycleId` — `MAX(RIGHT(xsm_cycle_id, 10))` over audit rows matching `^CYC[0-9]{10}$`, plus
   one → e.g. `CYC0000000042`.
3. Insert `xsm_asset_refresh_audit` with the resolved payload, `status = 'PENDING'`, `RETURNING xsm_id`.
4. Respond `201` with `request_id` (audit `xsm_id`), `cycle_id`, `"QUEUED"`.
5. On the next tick, `processAssetRefresh(requestId, cycleId, payload, actor, "API", tz, fmt)`:

```mermaid
flowchart TD
    A[audit → PROCESSING] --> B[buildWhereClauseForPayload]
    B --> C[SELECT * FROM config_items WHERE ...]
    C -->|0 rows| Z[audit COMPLETED, all counters 0]
    C --> D[deduplicateCiIds]
    D --> E[transformToAssetRefresh per eligible row]
    E --> F[insertBatches: 5000 rows per INSERT ... SELECT FROM jsonb_to_recordset]
    F --> G{batchFailures?}
    G -->|0| H[COMPLETED]
    G -->|>0 and some inserted| I[PARTIAL_SUCCESS]
    G -->|>0 and none inserted| J[FAILED]
    H & I & J --> K[update audit counters + structured log incl. executionTimeMs]
    C -.exception.-> X[audit FAILED, failures=1]
```

Clients poll the audit row (by `request_id` / `cycle_id`) for the outcome; this service has no status
endpoint for it.

### 4.7 Bulk (`POST /bulk/:id`) — synchronous

`:id` is a comma-separated list of CI IDs (`/bulk/101,102,103`).

1. Parse ids, keep finite positive numbers.
2. `SELECT * FROM config_items WHERE ci_id = ANY($1::int[])`.
3. All rows must share one `company_id`; c2c check on that company.
4. New cycle ID; audit row inserted directly as `PROCESSING` with `xsm_scheduler_execution = 'BULK_API'`
   and payload `{ ci_ids }`.
5. Dedup. If nothing is eligible: audit `COMPLETED`, respond `400 CI_ALREADY_IN_ACTIVE_REFRESH` with the
   duplicate ids.
6. Transform, batch insert, update audit (`FAILED` only when every batch failed, otherwise `COMPLETED` —
   bulk has no `PARTIAL_SUCCESS`).
7. `201` with `"<n> records created successfully."`.

### 4.8 Deduplication

`deduplicateCiIds(rows)`:

- Queries `SELECT xsm_old_ci_id FROM asset_refresh WHERE xsm_old_ci_id = ANY($1)`. Any CI that already has
  **any** `asset_refresh` row is a duplicate (no status filter — see [Known gaps](#known-gaps-and-risks)).
- Also drops repeats of the same `ci_id` within the request.
- If the lookup errors it logs a warning and continues **without** DB dedup.
- Returns `eligibleRows`, `duplicatesSkipped`, `existingCiIds`, and `isDuplicate[]` parallel to the input
  (used by preview).

### 4.9 Transform: `config_items` → `asset_refresh`

`transformToAssetRefresh(row, actor, nowMs, cycleId)`:

| Group | Mapping highlights |
|---|---|
| Identity | `ci_name`, `ci_code`, `purchase_order_number → xsm_pr_number`, `ci_id → xsm_old_ci_id`, serial, model id/name, manufacturer id/name, warranty date |
| Assigned user | First element of `assigned_user` (JSON string or array) → `xsm_assigned_user_id/name` |
| Ownership | owner, business owner, technical owner (id + name), company id/name, environment |
| Network | vendor/seller, domain, host, IP, MAC, scheduled return date, actual return date (`actual_retun_date` — source column is misspelled) |
| Classification | category, sub-category, `class_id`, `type`, location, cost centre, `ci_group_details` |
| JSON blocks | `xsm_new_asset_details`, `xsm_asset_deployment_details`, `xsm_asset_return_details`, `xsm_asset_disposal_details` |
| CI status | `status → xsm_status_id`, `sub_status → xsm_sub_status_id`, `sub_status_name`, `status_name → xsm_status`, `sku` |
| Refresh status | `xsm_asset_refresh_status = 'Draft'`, `xsm_asset_refresh_sub_status = 'Draft'`, status ids `null` |
| Audit | `xsm_refresh_cycle_id`, created/updated by = actor, created/updated date = `Date.now()` (**milliseconds**) |

`xsm_number` is generated by the column default
`generate_custom_id('PLVL', 'bluadmin.refresh_number_seq')`.

---

## 5. Stage 2 — initial notification

```mermaid
sequenceDiagram
    participant DB as asset_refresh (INSERT)
    participant TR as trg_notify_asset_refresh_insert
    participant L as notificationListener.js
    participant MN as manageNotifications
    participant K as Kafka (notification topic)

    DB->>TR: AFTER INSERT, FOR EACH ROW
    alt xsm_owner_id IS NOT NULL
        TR->>L: pg_notify('ci-notification-channel', {operation:'asset_refresh_insert', ...row})
        L->>L: getCiNotificationEventType → Refresh_Initiated
        alt HAM_NOTIFICATION_ENABLER = TRUE
            L->>MN: manageNotifications([payload], 'Refresh_Initiated')
            MN->>MN: build event (refreshNumber, cycle, statuses...); TO owner, CC assigned user
            MN->>K: kafkaProducer(payload, notifCreateTopic, key=refreshNumber)
            MN->>DB: status='Pending User Response', sub='Notification Sent',<br/>notification_sent_timestamp=now (s), reminder_count=0
        else flag not TRUE
            L->>L: log and skip
        end
    else no owner
        TR->>TR: no notification
    end
```

Consequences worth knowing:

- Records whose CI has **no owner** stay in `Draft` and never enter the reminder flow.
- If `HAM_NOTIFICATION_ENABLER` is not `TRUE`, or the notification has no resolvable recipient, records
  also stay in `Draft`.
- `xsm_notification_sent_timestamp` is the anchor for the first reminder.

---

## 6. Status model

```mermaid
stateDiagram-v2
    [*] --> Draft: insert (Draft / Draft)
    Draft --> PendingUserResponse: Refresh_Initiated sent<br/>(sub: Notification Sent)
    PendingUserResponse --> PendingUserResponse: reminder sent<br/>(sub: Reminder Sent)
    PendingUserResponse --> OnHold: user snoozes (UI)<br/>(sub: Snoozed)
    OnHold --> PendingUserResponse: snooze date passed<br/>(sub: Re-opened, snooze_count+1)
    PendingUserResponse --> Defaulted: governance limit hit<br/>(sub: Default Action Applied)
    Defaulted --> InProgress: default = Opt-In<br/>(sub: Auto Accepted, consent=Accepted)
    Defaulted --> NotRefreshed: default = Opt-Out<br/>(sub: Auto Declined, consent=Declined)
    PendingUserResponse --> InProgress: user accepts (UI)
    PendingUserResponse --> NotRefreshed: user declines (UI)
```

Status strings come from `MESSAGE_CONSTANTS.ASSET_REFRESH_*` in
[utils/messageConstants.js](../utils/messageConstants.js): `Pending User Response`, `On Hold`,
`In Progress`, `Not Refreshed`, `Defaulted`; sub-statuses `Notification Sent`, `Reminder Sent`, `Snoozed`,
`Re-opened`, `Approval Pending`, `User Declined`, `Default Action Applied`, `Auto Accepted`,
`Auto Declined`. `Draft` is a literal in the transform.

User responses (accept / decline / snooze, `xsm_consent_response`, `xsm_snooze_date`) are written by the UI
or another service — not by this repo. This service only reads them in the scheduler.

---

## 7. Stage 3 — reminder scheduler

Entry: `POST /cmdb/api/assetrefresh/scheduler/process` → `processAssetRefreshReminders(decodedJWT,
x-user-payload)`. Something external (e.g. a CronJob) must call it; there is no in-process timer.

### 7.1 Governance settings

From `bluadmin.xsm_cmdb_settings` where `xsm_module = 'refresh'`, not archived, latest `xsm_id`, for the
**caller's** company (`c2c`, or `company_id` when `c2c` is empty). Defaults when missing:

| Setting | Column | Default |
|---|---|---|
| Reminder interval (days) | `xsm_reminder_frequency` | 5 |
| Max reminders | `xsm_max_reminders` | 3 |
| Max snoozes | `xsm_max_snooze_count` | 3 |
| Max opt-outs | `xsm_max_opt_out_count` | 3 |
| Default action | `xsm_default_action` | `Opt-Out` |

### 7.2 Algorithm

```mermaid
flowchart TD
    S[Start] --> J[Resolve JWT: request token, else app_ident secret;<br/>decode via minJwtAPIMethod if claims missing]
    J --> E[processExpiredSnoozes:<br/>On Hold/Snoozed with snooze_date ≤ now →<br/>Pending User Response/Re-opened, clear consent, snooze_count+1]
    E --> G[Load governance settings]
    G --> C[getReminderCandidates]
    C --> CL{classify each candidate}
    CL -->|snooze_count ≥ max OR opt_out_count ≥ max| LR[limitsReached]
    CL -->|consent = declined / opt-out| DC[declined]
    CL -->|isReminderEligible| EL[eligible]
    CL -->|otherwise| SK[skip this run]
    DC --> DP[opt_out_count+1;<br/>if new count ≥ max → limitsReached<br/>else clear consent_response + snooze_date]
    DP --> LR
    LR --> DA[applyGovernanceDefaultAction:<br/>1) Defaulted / Default Action Applied<br/>2) Opt-In → In Progress / Auto Accepted / Accepted<br/>   else → Not Refreshed / Auto Declined / Declined]
    EL --> RM[per record: re-read; if consent is snooze/decline → bump counter;<br/>send Refresh_Reminder (TO owner, CC assigned user)]
    RM --> BU[batch update: reminder_count+1, last_reminder=now,<br/>sub_status = Reminder Sent]
    BU --> R[Return summary]
    DA --> R
```

**Candidates** (`getReminderCandidatesQuery`): `xsm_notification_sent_timestamp IS NOT NULL`, status
`Pending User Response`, not archived, and consent is `NULL`, or snoozed with an elapsed/empty snooze date,
or `declined`/`opt-out`. Candidates are **not** filtered by company.

**Reminder eligibility** (`isReminderEligible`):

```text
reminderCount >= maxReminders            → not eligible
reference = reminderCount == 0 ? notification_sent_timestamp : last_reminder_timestamp
reference missing                        → not eligible
eligible when now >= reference + frequency * 86400
```

With defaults, an owner gets the initial notification on day 0 and reminders on days 5, 10 and 15. After
the third reminder the record stays in `Pending User Response` with no further reminders (see
[Known gaps](#known-gaps-and-risks) — the no-response default action is not wired in).

Notification failures are counted, not fatal: reminder tracking is updated for every attempted record,
including ones whose send failed.

### 7.3 Response

```json
{
  "success": true,
  "data": [{
    "totalCandidates": 0, "eligibleRefreshes": 0, "remindersUpdated": 0,
    "successfulNotifications": 0, "failedNotifications": 0,
    "defaultActionsApplied": 0, "snoozeCandidates": 0, "executionTimeMs": 0
  }]
}
```

(`successfulNotifications` / `failedNotifications` are omitted when there were no eligible records.)

---

## 8. Data model

| Table | Role | Defined in |
|---|---|---|
| `bluadmin.asset_refresh` | One row per CI per refresh campaign; status, consent, reminder counters. | [cmdb_ddl_27_2.sql](../resources/db/changelog/ddl/cmdb_ddl_27_2.sql), altered in 27_3, 28_2 |
| `bluadmin.xsm_asset_refresh_audit` | One row per create/bulk request: payload, cycle id, status, counters. | [cmdb_ddl_28_2.sql](../resources/db/changelog/ddl/cmdb_ddl_28_2.sql) |
| `bluadmin.xsm_cmdb_settings` | Governance settings per company (`xsm_module = 'refresh'`); renamed from `xsm_asset_refresh_default_attributes`. | [cmdb_ddl_28_4.sql](../resources/db/changelog/ddl/cmdb_ddl_28_4.sql) |
| `bluadmin.config_items` | Source of assets. | — |
| `attribute_master`, `ci_attribute_mapping` | Dynamic attributes for legacy filters and `GET /attributes`. | — |

Key `asset_refresh` columns used by the logic:

| Column | Used for |
|---|---|
| `xsm_id`, `xsm_number` (`PLVL…`) | Identity; `xsm_number` is the Kafka key |
| `xsm_refresh_cycle_id` | Links to the audit row's `xsm_cycle_id` |
| `xsm_old_ci_id` | Source CI; dedup key |
| `xsm_asset_refresh_status`, `xsm_asset_refresh_sub_status` | State machine (§6) |
| `xsm_notification_sent_timestamp`, `xsm_last_reminder_timestamp`, `xsm_reminder_count` | Reminder timing (epoch seconds) |
| `xsm_consent_response`, `xsm_snooze_date`, `xsm_snooze_count`, `xsm_opt_out_count`, `xsm_response_timestamp` | User response and governance |
| `xsm_archived` | Excludes a record from all scheduler queries |
| `xsm_company_id`, `xsm_site_location`, `xsm_sku` | Also read by forecasting (`models/forecast.js` → `queryAssetRefreshCount`) |

Audit statuses: `PENDING` → `PROCESSING` → `COMPLETED` / `PARTIAL_SUCCESS` / `FAILED`.
`xsm_scheduler_execution` is `API` or `BULK_API`.

Indexes added for this feature include `idx_asset_refresh_draft (xsm_old_ci_id, xsm_asset_refresh_status)`
and `config_items(warranty_expiration_date)`, `config_items(status_name)`
([cmdb_ddl_28_3.sql](../resources/db/changelog/ddl/cmdb_ddl_28_3.sql)).

---

## 9. Configuration

| Item | Effect |
|---|---|
| `HAM_NOTIFICATION_ENABLER=TRUE` | Required for the listener to send `Refresh_Initiated`. Without it records stay `Draft`. |
| Kafka producer config / `notifCreateTopic` | Destination for `Refresh_Initiated` and `Refresh_Reminder`. |
| `permissionmatrix` rows | Each `/cmdb/api/assetrefresh/...` path needs a row for the calling role, or `SEC_MIDDLEWARE` returns 401. |
| `xsm_cmdb_settings` (`xsm_module='refresh'`) | Governance limits (§7.1). |
| JWT `time_zone`, `date_format`, `c2c`, `company_id` | Date interpretation and tenancy. |

---

## 10. Security and tenancy

- All SQL values are bound (`$n`). Column names are either from a fixed allow-list (legacy) or validated
  against a strict pattern **and** the live `config_items` column list (criteria tree). Operators come from
  fixed maps.
- Company scoping: every generated `WHERE` begins with `company_id = $1`. The company is authorized via
  `c2c` unless the caller is role 69 (`c2c_check === false`).
- Bulk requests are limited to CIs of a single, authorized company.

---

## 11. Tests

| Area | Test file |
|---|---|
| Endpoints | `__test__/routes/assetrefresh*.test.js` (create, criteria, endpoints, legacy) |
| Helpers | `__test__/shared/helper/assetRefresh/*.test.js` |
| Scheduler | `__test__/config/functions.assetRefreshReminders.test.js` |
| Listener / notifications | `__test__/config/notificationListener.test.js`, `functions.manageNotifications.test.js` |

```bash
npx jest __test__/routes/assetrefresh __test__/shared/helper/assetRefresh __test__/config/functions.assetRefreshReminders.test.js
```

---

## Known gaps and risks

These come from reading the code. None of them have been verified against a running system.

| # | Area | Observation | Impact |
|---|---|---|---|
| 1 | Error handling | `runDbQuery` → `psqlQuery` returns `{errMessage}` instead of throwing. `insertBatches` only counts failures in `catch`, so a failed batch INSERT is counted as **created**. | Audit can report `COMPLETED` with wrong `records_created`; bulk returns 201 when nothing was inserted. |
| 2 | Error handling | In `processAssetRefresh`, a failed `config_items` SELECT returns `{errMessage}`; `rows.length` is `undefined`, so the run is marked `COMPLETED` with 0 assets. | Silent failure. |
| 3 | Error handling | A failed dedup lookup makes `.map` throw on the error object; that is caught and dedup is skipped. | The same CI can be added to two campaigns. |
| 4 | Dedup | `checkExistingDraftCiQuery` has no status filter, despite the comment "active Draft record". Any historical `asset_refresh` row blocks the CI. | A CI can never be refreshed a second time (e.g. after `Not Refreshed`). |
| 5 | Auth | `POST /preview` has no `AUTHZ_MIDDLEWARE`, unlike every other route in the file. | Inconsistent authorization; confirm whether intended. |
| 6 | Tenancy | Criteria-tree path trusts `company_name.value.id` with no Foundation lookup. It is still c2c-checked, but role 69 bypasses that. | Low risk; worth noting. |
| 7 | Scheduler | Governance settings are loaded for the caller's company, but candidates span **all** companies. If `c2c` is a list (`"1,2,3"`), the settings lookup matches nothing and defaults apply. | Wrong limits for multi-tenant runs. |
| 8 | Scheduler | `getNoResponseCandidatesQuery` / `processNoResponseDefaultActions` (default action after max reminders with no reply) are exported but **never called**. | Records with no response stay `Pending User Response` forever after the last reminder. |
| 9 | Scheduler | `validateSnoozeAction`, `validateOptOutAction` are exported but unused here, and call `getAssetRefreshDefaultSettings()` with no company id. | Dead code, or a bug if another caller relies on it. |
| 10 | Concurrency | `generateNextCycleId` is `MAX + 1` with no lock. Sequence `refresh_cycle_seq` exists but is unused. | Two concurrent requests can share a cycle id. |
| 11 | Units | `xsm_created_date` / `xsm_updated_date` are written in **milliseconds**; all scheduler timestamps and audit `xsm_*_on` are **seconds**. | Mixed units for consumers. |
| 12 | Dates | `jwtDateFormat` is passed to `parseDateWithTz` but ignored; only `DD-MM-YYYY`, `YYYY-MM-DD` and ISO instants are parsed. `MM-DD-YYYY` input is rejected or misread. | Behaviour differs from the user's configured format. |
| 13 | Caching | `getConfigItemsColumnTypes` caches for the process lifetime, though comments say "per request". | New `config_items` columns need a pod restart to become filterable. |
| 14 | Legacy filters | Unknown legacy keys that are not attributes are logged and **ignored**. A typo silently widens the selection (company scoping still applies). | Larger campaign than intended. |
| 15 | Notification | No owner → no `pg_notify`; `HAM_NOTIFICATION_ENABLER` off → no send. Both leave records in `Draft` indefinitely. | Stuck records; no retry path. |
