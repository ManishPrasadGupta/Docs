# CMDB Microservice: Onboarding Guide

This guide is for developers who are new to the CMDB service. It explains what the service does, how a request moves through it, how the background jobs work, and how code goes from your laptop to Kubernetes. Each section points to the real file, so you can open the code next to the explanation.

> **How to read the diagrams.** They are written in [Mermaid](https://mermaid.js.org/). GitLab renders them automatically. In VS Code, install a Mermaid preview extension (for example "Markdown Preview Mermaid Support") and open the Markdown preview.

> **Accuracy note.** This guide was written from the `dev` branch on 2026-12-04, by reading the code. Code excerpts are trimmed to the relevant lines. Line numbers will drift as the code changes, so search by function name if a link no longer matches.

---

## Table of contents

1. [What a CMDB is](#1-what-a-cmdb-is)
2. [The big picture](#2-the-big-picture)
3. [Repository map](#3-repository-map)
4. [What happens at startup](#4-what-happens-at-startup)
5. [The lifecycle of an HTTP request](#5-the-lifecycle-of-an-http-request)
6. [Authentication and authorization: `SEC_MIDDLEWARE`](#6-authentication-and-authorization-sec_middleware)
7. [Code layering: legacy and current style](#7-code-layering-legacy-and-current-style)
8. [Walkthrough: one endpoint through all four layers](#8-walkthrough-one-endpoint-through-all-four-layers)
9. [Responses, errors and logging](#9-responses-errors-and-logging)
10. [Database access](#10-database-access)
11. [Multi-tenancy (`c2c`)](#11-multi-tenancy-c2c)
12. [Core business flow: creating a Configuration Item](#12-core-business-flow-creating-a-configuration-item)
13. [Asynchronous processing and eventing](#13-asynchronous-processing-and-eventing)
14. [GraphQL](#14-graphql)
15. [Configuration, secrets and feature flags](#15-configuration-secrets-and-feature-flags)
16. [Database migrations (Liquibase)](#16-database-migrations-liquibase)
17. [Build, CI/CD and deployment](#17-build-cicd-and-deployment)
18. [Your daily developer workflow](#18-your-daily-developer-workflow)
19. [Recipe: adding a new endpoint](#19-recipe-adding-a-new-endpoint)
20. [Gotchas](#20-gotchas)
21. [Where `CLAUDE.md` differs from the code](#21-where-claudemd-differs-from-the-code)
22. [Suggested learning path](#22-suggested-learning-path)

---

## 1. What a CMDB is

A **Configuration Management Database** stores every IT item that an organization manages, and how those items relate to each other. This service is the CMDB for HCL's XSM/SX platform.

| Term | Meaning | Main table |
|---|---|---|
| **CI (Configuration Item)** | One managed item: a server, laptop, application, licence, service. | `config_items` |
| **Class** | The type of a CI, for example "Server" or "Laptop". Classes form a parent/child hierarchy. | `class_master` |
| **Attribute** | A field defined on a class. Child classes inherit their parents' attributes. | `attribute_master`, `ci_attribute_mapping` |
| **Category** | A further grouping inside a class. | `category_master_v` |
| **Relationship** | A link between two CIs ("runs on", "depends on"), or between a CI and a work item or offering. | `ci_ci_relationship`, `ci_wi_relationship`, `ci_offering_relationship`, `relationship_master` |
| **Status / Sub-status** | The lifecycle state of a CI. Values come from the Foundation service. | `status`, `substatus` |
| **Company / tenant** | Customer organization. All data is scoped per company. | `company_id` column on most tables |

The table names come from the queries in the code. The diagram below is a conceptual view of how they connect. It is **inferred from query usage, not from the DDL**, so check `resources/db/changelog/ddl/` for the exact columns and keys.

```mermaid
erDiagram
    class_master ||--o{ class_master : "parent_class_id"
    class_master ||--o{ attribute_master : "defines"
    class_master ||--o{ config_items : "types"
    config_items ||--o{ ci_attribute_mapping : "attribute values"
    attribute_master ||--o{ ci_attribute_mapping : "describes"
    config_items ||--o{ ci_ci_relationship : "from / to"
    relationship_master ||--o{ ci_ci_relationship : "relationship type"
    config_items ||--o{ ci_wi_relationship : "linked work items"
    config_items ||--o{ attachments : "files"
```

---

## 2. The big picture

The CMDB is one Node.js 20 + Express 4 service. Each Kubernetes pod runs:

- the **app container** (`app.js`),
- an **init container** that runs the Liquibase database migrations before the app starts,
- an optional **`tbs-helm` sidecar** (enabled by `tbs.enabled`).

The service exposes REST under `/cmdb/...` plus one GraphQL endpoint. It also runs background listeners, a poller and a Kafka consumer inside the same process.

```mermaid
flowchart LR
    subgraph Clients
        UI["XSM / SX UI"]
        OtherMS["Other XSM microservices"]
        Cron["K8s CronJob<br/>updateStatusId"]
    end

    subgraph Pod["CMDB pod (Kubernetes)"]
        LB["init: lb-migrate<br/>(Liquibase)"]
        App["cmdb app<br/>Express on /cmdb"]
        TBS["tbs-helm sidecar<br/>(optional)"]
    end

    PG[("PostgreSQL<br/>schema bluadmin")]
    Foundation["Foundation service<br/>user claims, menus, statuses"]
    Kafka[["Kafka"]]
    Store[("S3 or MinIO<br/>attachments")]
    Secrets["AWS Secrets Manager<br/>or OpenBao/Vault"]
    Redis[("Redis<br/>authz filters")]

    UI --> App
    OtherMS --> App
    Cron -->|"GET /cmdb/api/cron/updatecistatus"| App
    LB -->|"schema changes"| PG
    App -->|"SQL via pg Pool"| PG
    PG -.->|"LISTEN/NOTIFY"| App
    App -->|"user-auth-claims, menu lists"| Foundation
    App <-->|"produce / consume"| Kafka
    App --> Store
    App --> Secrets
    App --> Redis
```

---

## 3. Repository map

| Path | What lives there |
|---|---|
| [`app.js`](../app.js) | Entry point: starts background jobs, registers middleware and all routes, error handler, `app.listen`. |
| [`config/`](../config) | Infrastructure: middleware, DB pool, logger, Kafka, secrets, storage, LISTEN/NOTIFY listeners. [`config/functions.js`](../config/functions.js) is a large shared helper file (about 5.4k lines) that contains `psqlQuery`. |
| [`routes/api/`](../routes/api) | One Express router per resource, mounted in `app.js`. Most routes are legacy style (logic in the route file). |
| [`routes/api/configItems/`](../routes/api/configItems) | The config-items handlers, split by concern (`create.js`, `update.js`, `query.js`, `v2Search.js` and others). [`config_items.js`](../routes/api/config_items.js) only wires them up. |
| [`controllers/`](../controllers) | Current style: HTTP layer only. |
| [`services/`](../services) | Current style: validation, tenancy, business rules. |
| [`models/`](../models) | Current style: parameterized SQL only. |
| [`shared/helper/`](../shared/helper) | Cross-cutting features: `outbound/` (outbox to Kafka), `kafkaEvents/` (consumer, retry sweeper), `authz/` (row-level filters), `assetRefresh/`, `assetVerification/`, `discovery/`. |
| [`utils/`](../utils) | Constants (`RESPONSE_CODE`, `MESSAGE_CONSTANTS`, `ERROR_MESSAGE`), `getSafeErrorMessage`, pagination, HTTP retry. |
| [`graphql/`](../graphql) | GraphQL schemas and resolvers. |
| [`resources/db/changelog/`](../resources/db/changelog) | Liquibase migrations (`ddl/`, `dml/`, `db.changelog-master.xml`). |
| [`cmdb-helm/`](../cmdb-helm) | Helm chart and per-environment values. |
| [`Jenkinsfile`](../Jenkinsfile), [`DockerfileLB2`](../DockerfileLB2) | CI/CD pipeline and the Liquibase image. |
| [`__test__/`](../__test__) | Jest unit tests. The folder layout mirrors the source folders. |
| [`.claude/CLAUDE.md`](../.claude/CLAUDE.md), [`.claude/unit-test-instructions.md`](../.claude/unit-test-instructions.md) | Team conventions. Read both before you write code or tests. |

---

## 4. What happens at startup

`npm start` runs `nodemon app.js`. Requiring `app.js` starts several things as side effects, before the server begins listening:

```mermaid
flowchart TD
    A["require('dotenv').config()"] --> B{"OTEL_ENABLER?"}
    B -->|true| B1["Start OpenTelemetry SDK"]
    B --> C{"ELASTIC_APM_ENABLED?"}
    C -->|true| C1["Start Elastic APM"]
    C --> D["require notificationListener.js<br/>and cmdbStagingListener.js<br/>(both auto-start LISTEN on load)"]
    D --> E{"KAFKA_DLM_OUTBOUND_ENABLER?"}
    E -->|TRUE| E1["Outbox listener + fallback poller"]
    E --> F{"ASSET_VERIFICATION_JOB_ENABLER?"}
    F -->|TRUE| F1["Asset verification poller"]
    F --> G{"KAFKA_CONSUMER_ENABLER?"}
    G -->|TRUE| G1["require kafkaConfig.js:<br/>fetch secrets, then start<br/>consumer + retry sweeper"]
    G --> H["Build Express app:<br/>helmet, CORS, memory guard,<br/>body parsers, health routes"]
    H --> I["app.use(SEC_MIDDLEWARE)"]
    I --> J["Mount /cmdb/api/* routers<br/>+ /cmdb/api/graphql"]
    J --> K["404 catch-all + error handler"]
    K --> L["app.listen(PORT)"]
```

Source: [`app.js:8-97`](../app.js) for the background jobs, then [`app.js:136-479`](../app.js) for the Express setup.

> **Watch out.** `ELASTIC_APM_ENABLED` and `IMPORT_DATA` are read with `.toLowerCase()` / `.toUpperCase()` without a guard. If either variable is missing from your `.env`, the app crashes at startup.

---

## 5. The lifecycle of an HTTP request

### 5.1 Middleware order

```mermaid
flowchart LR
    R(["Incoming request"]) --> H1["helmet<br/>security headers"]
    H1 --> H2["CORS<br/>per-request check"]
    H2 --> H3["memoryGuard<br/>503 if heap above limit"]
    H3 --> H4["bodyParser<br/>JSON / urlencoded, 50mb"]
    H4 --> P{"Public route?<br/>/cmdb, /cmdb/api/readiness,<br/>/cmdb/appstate"}
    P -->|yes| PUB["Handled directly,<br/>no auth"]
    P -->|no| SEC["SEC_MIDDLEWARE<br/>JWT + permission matrix"]
    SEC --> RT["Route module<br/>/cmdb/api/..."]
    RT --> OPT["Per-route middleware<br/>SANITIZE_DATA, fetchStatusDataMiddleware,<br/>AUTHZ_MIDDLEWARE"]
    OPT --> HAN["Handler<br/>legacy route or controller"]
    HAN --> RESP(["sendResponse"])
    RT -.->|"no match (GET)"| NF["404 catch-all"]
    HAN -.->|"thrown error"| EH["Central error handler"]
    NF -.-> EH
```

### 5.2 Sequence for an authenticated request

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant E as Express (app.js)
    participant S as SEC_MIDDLEWARE
    participant F as Foundation service
    participant DB as PostgreSQL
    participant H as Route / Controller

    C->>E: GET /cmdb/api/classes/10/attributes<br/>headers: auth token, x-user-payload
    E->>E: helmet, CORS, memory guard, body parse
    E->>S: next()
    S->>S: jwt.verify(token, cached signing key)
    S->>F: GET /api/user-auth-claims
    F-->>S: decoded claims (user_id, company_id, c2c, role_id, VALENCY...)
    S->>S: req.decodedJWT = claims<br/>req.c2c_check = role 69 ? false : true
    S->>S: check VALENCY and DB_VENDOR
    S->>DB: SELECT regex FROM permissionmatrix<br/>(cached for 60 s per method + roles)
    DB-->>S: regex list
    S->>S: regex.test(req.path)?
    S->>H: next() inside requestContext
    H->>DB: psqlQuery(...)
    DB-->>H: rows
    H-->>C: sendResponse(res, {...})
```

### 5.3 Route mount points

All of these sit behind `SEC_MIDDLEWARE` ([`app.js:358-406`](../app.js)):

| Mount path | Router file | Style |
|---|---|---|
| `/cmdb/api/config_items` | `routes/api/config_items.js` → `routes/api/configItems/*` | Legacy, split into folder |
| `/cmdb/api/v1/config-item` | `routes/api/config_items_v1.js` → `configItemsV1/*` | Legacy |
| `/cmdb/api/classes` | `routes/api/classes.js` | Mixed: most legacy, `/:class_id/attributes` uses a controller |
| `/cmdb/api/tags` | `routes/api/tags.js` | **Current** |
| `/cmdb/api/forecast`, `/cmdb/api/integration`, `/cmdb/api/autoPurchaseOrder` | matching files | Current (controllers exist) |
| `/cmdb/api/categories`, `/relationships`, `/attachments`, `/audit`, `/chain`, `/contracts`, `/event`, `/ci_config`, `/barcode_profile`, `/discoveryProcessing`, `/assetrefresh`, `/cron`, `/menulist`, `/disclaimer`, `/patchdata` | matching files | Legacy |
| `/cmdb/api/importData` | `routes/api/import_data.js` | Only when `IMPORT_DATA=TRUE` |
| `/cmdb/tbs/pgl` | `routes/api/pgl.js` | Legacy |
| `/cmdb/api/graphql` | `graphql/*` | GraphQL |

> Some routers are mounted twice in `app.js` (for example `config_items` and `classes`). Express runs the first match, so this is harmless but redundant. Leave it alone unless you own that cleanup.

---

## 6. Authentication and authorization: `SEC_MIDDLEWARE`

File: [`config/middleware.js`](../config/middleware.js). This is the **only** auth layer. It runs for every route registered after it.

```mermaid
flowchart TD
    S([Request]) --> K["Load JWT signing key once<br/>(cached in module variable)"]
    K --> V{"VALENCY env set?"}
    V -->|no| E400a["400 VALENCY_EMPTY"]
    V -->|yes| T{"Token header present?<br/>header name = CLIENT_PAYLOAD_KEY"}
    T -->|no| E401a["401 REQUEST_VALIDATION_NOT_FOUND"]
    T -->|yes| J["jwt.verify(token)"]
    J -->|invalid| E400b["400 Error Occurred ..."]
    J --> U{"x-user-payload header?"}
    U -->|yes| D["Call Foundation /api/user-auth-claims<br/>req.decodedJWT = claims<br/>req.c2c_check = !role_id.includes('69')"]
    U -->|no| E400c["decoded is undefined, so the next<br/>check throws, giving 400"]
    D --> VC{"claims.VALENCY == VALENCY?"}
    VC -->|no| E400d["400 REQUEST_KEY_VALIDATION"]
    VC -->|yes| DBV{"DB_VENDOR == POSTGRES?"}
    DBV -->|no| E401b["401 DB_NOT_SUPPORTED"]
    DBV -->|yes| PM["Load regexes from bluadmin.permissionmatrix<br/>WHERE http_METHOD = 1 AND role_id IN (roles)"]
    PM --> PT{"regex matches req.path?"}
    PT -->|no| E401c["401 UNAUTHORIZED"]
    PT -->|yes| N(["next() inside requestContext<br/>(carries impersonatedBy)"])
```

The permission check, trimmed from [`config/middleware.js`](../config/middleware.js):

```js
const loadPermissionRegex = async req => {
  const sqlQuery = `select regex from bluadmin.permissionmatrix
                    where http_${req.method} = 1
                    and role_id in (${req.decodedRoleIds})`;
  let result = await psqlQuery(sqlQuery, []);
  result = result.map(item => item.regex);
  return result.length > 0 ? new RegExp(result.join("|")) : null;
};
```

**Key consequence:** when you add a new route, you must also add a row to `bluadmin.permissionmatrix` (through a DML Liquibase changeset). Without it, every call to the new route returns **401**, even with a valid token. The lookup is cached for `PERMISSION_CACHE_TTL_MS` (default 60 000 ms), so a new row can take up to a minute to apply on a running pod.

### Optional per-route middleware

| Middleware | What it does | Used by |
|---|---|---|
| `SANITIZE_DATA` | Checks body, params, query and the `query` header for SQL/HTML injection. Only active when `SANITIZE_ENABLER=TRUE`. Returns 400 on a hit. | Most `GET` routes |
| `fetchStatusDataMiddleware` | Calls Foundation for the company's Status and Sub-status menus and puts the result on `req.status`. | Config-item create, update, list |
| `AUTHZ_MIDDLEWARE` | Reads the row-level filter from the `authz-filter` header, or from Redis via `authz-filter-id` when `AUTHZ_REDIS_ENABLED=TRUE`. Sets `req.authz`. Returns 403 on a bad filter. | `GET /config_items/V2` |

---

## 7. Code layering: legacy and current style

The codebase is in the middle of a migration. Both styles are live. **Use the current style for all new work.**

```mermaid
flowchart TB
    subgraph Legacy["Legacy style (most existing code)"]
        LR["routes/api/*.js<br/>routing + validation + SQL + business logic"]
        LQ["config/queryStaging.js<br/>SQL string constants"]
        LF["config/functions.js<br/>about 200 shared helpers"]
        LR --> LQ
        LR --> LF
    end

    subgraph Current["Current style (use this for new code)"]
        CR["routes/api/tags.js<br/>router only"] --> CC["controllers/*.js<br/>HTTP only: call service, sendResponse"]
        CC --> CS["services/*.js<br/>validation, tenancy, rules<br/>returns {status, message, success} on failure"]
        CS --> CM["models/*.js<br/>parameterized SQL via psqlQuery"]
    end

    LF --> PG[("PostgreSQL")]
    CM --> PG
```

| Layer | Does | Does not |
|---|---|---|
| Route | Map URL and method to middleware and a controller method. | Contain logic. |
| Controller | Read `req`, call the service, turn the result into `sendResponse`, catch and log errors. | Run SQL or business rules. |
| Service | Validate input, resolve tenancy, apply business rules. Return `{status, message, success:false}` on failure instead of throwing. | Touch `req` / `res`. |
| Model | Run one parameterized SQL statement through `psqlQuery`. | Validate or branch on business rules. |

The cleanest reference implementation is **`classes.js`**, which exists at all four layers.

---

## 8. Walkthrough: one endpoint through all four layers

Endpoint: `GET /cmdb/api/classes/:class_id/attributes`. It returns the active attributes of a class, **including attributes inherited from parent classes**.

```mermaid
sequenceDiagram
    participant R as routes/api/classes.js
    participant C as controllers/classes.js
    participant S as services/classes.js
    participant M as models/classes.js
    participant DB as PostgreSQL

    R->>C: SANITIZE_DATA, then getAttributesByClass(req, res)
    C->>S: getAttributesByClass({ jwt: req.decodedJWT, params })
    alt class_id is not digits
        S-->>C: { status: 400, message: CLASS_ID_NOT_INTEGER, success: false }
        C-->>R: sendResponse(res, data) gives 400
    else valid
        S->>S: resolve company IDs from c2c or company_id
        S->>M: getAttributesByClass({ classId, companyIds })
        M->>DB: recursive CTE over class_master + attribute_master
        DB-->>M: rows
        M-->>S: rows (or { errMessage })
        S-->>C: rows
        C-->>R: sendResponse(res, { status: 200, data, flag: true })
    end
```

**Route**: [`routes/api/classes.js:675`](../routes/api/classes.js)

```js
router.get("/:class_id/attributes", SANITIZE_DATA, classesController.getAttributesByClass);
```

**Controller**: [`controllers/classes.js`](../controllers/classes.js)

```js
exports.getAttributesByClass = async (req, res) => {
  try {
    const data = await classesService.getAttributesByClass({
      jwt: req.decodedJWT,
      params: req.params,
    });
    if (data?.status && data.status !== RESPONSE_CODE.OK) {
      return sendResponse(res, data);
    }
    return sendResponse(res, { status: RESPONSE_CODE.OK, data, flag: true });
  } catch (error) {
    logger.error(`Error is ${getSafeErrorMessage(error)}`);
    return sendResponse(res, { status: RESPONSE_CODE.BAD_REQUEST, message: ERROR_MESSAGE.ERROR, flag: true });
  }
};
```

**Service**: [`services/classes.js`](../services/classes.js)

```js
exports.getAttributesByClass = async ({ jwt, params }) => {
  const classId = params.class_id;
  if (!/^\d+$/.test(String(classId))) {
    return { status: RESPONSE_CODE.BAD_REQUEST, message: MESSAGE_CONSTANTS.CLASS_ID_NOT_INTEGER, success: false };
  }

  let c2c = jwt.c2c == null || jwt.c2c == "" ? jwt.company_id : jwt.c2c;
  // ...normalise c2c into an array of trimmed strings: companyIds
  return await classesModel.getAttributesByClass({ classId, companyIds });
};
```

**Model**: [`models/classes.js`](../models/classes.js). The recursive CTE walks up the class hierarchy, so inherited attributes are included.

```sql
with recursive result (class_id, parent_class_id, company_id, lev) as (
  select r.class_id, r.parent_class_id, r.company_id, 0
  from class_master r
  where r.class_id = $1 and (r.company_id = ANY($2::int[]) OR r.company_id = 0)
  union all
  select p.class_id, p.parent_class_id, p.company_id, lev + 1
  from result c, class_master p
  where c.parent_class_id = p.class_id and lev <= 100
)
select am.attribute_id as "ATTRIBUTE_ID", am.attribute_name as "ATTRIBUTE_NAME", ...
from attribute_master am
where am.class_id in (select class_id from result where company_id = ANY($2::int[]) OR company_id = 0)
  and am.status = 'active'
order by am.attribute_name
```

**Test**: [`__test__/services/classes.test.js`](../__test__/services/classes.test.js). It mocks the layer below (the model), uses builder helpers, and follows Arrange/Act/Assert.

```js
jest.mock("../../models/classes", () => ({ getAttributesByClass: jest.fn() }));

const buildJwt = (overrides = {}) => ({ c2c: "1,2,3", company_id: "1", ...overrides });

describe("classesService.getAttributesByClass", () => {
  beforeEach(() => jest.clearAllMocks());

  it("returns the model result and calls the model once", async () => {
    // Arrange
    classesModel.getAttributesByClass.mockResolvedValue([]);

    // Act
    const result = await getAttributesByClass({ jwt: buildJwt(), params: { class_id: "10" } });

    // Assert
    expect(result).toEqual([]);
    expect(classesModel.getAttributesByClass).toHaveBeenCalledTimes(1);
  });
});
```

---

## 9. Responses, errors and logging

### `sendResponse`

Every response goes through [`config/responseHandler.js`](../config/responseHandler.js):

```js
sendResponse(res, { status, success = true, message, data, meta, flag = false, variable, error });
```

The `flag` option changes the response shape, and legacy clients depend on each shape:

| Call | Response body |
|---|---|
| `sendResponse(res, { status: 200, data: [1,2] })` | `{ "success": true, "data": [1,2], "statusCode": 200 }` |
| `sendResponse(res, { status: 200, data: [1,2], flag: true })` | `[1,2]` (bare data) |
| `sendResponse(res, { status: 400, message: "Bad", flag: true })` | `"Bad"` (bare message) |
| `sendResponse(res, { status: 200, data: x, variable: "items" })` | `{ "success": true, "items": x, "statusCode": 200 }` |

**Rule:** match the shape that the neighbouring endpoints already return. Changing it breaks the UI.

### Constants, never literals

- Status codes: `RESPONSE_CODE` in [`utils/responseCodeConstants.js`](../utils/responseCodeConstants.js)
- User-facing text: `MESSAGE_CONSTANTS` in [`utils/messageConstants.js`](../utils/messageConstants.js) and `ERROR_MESSAGE` in [`utils/errorMessageConstants.js`](../utils/errorMessageConstants.js)

### Logging

- Use the winston logger from [`config/logsetup.js`](../config/logsetup.js).
- **Never log a raw error object.** Always use `getSafeErrorMessage(err)` from [`utils/errorUtils.js`](../utils/errorUtils.js). This rule came out of SAST remediation.

```js
logger.error(`Error is ${getSafeErrorMessage(error)}`);
```

### Central error handler

Anything a handler throws ends up in the error handler at the bottom of [`app.js`](../app.js). It logs the controller name, URL and safe message, then returns `{ success: false, message, statusCode }` with `err.status` or 500.

---

## 10. Database access

### `psqlQuery`: the single entry point

Defined in [`config/functions.js`](../config/functions.js) (search for `const psqlQuery`).

```js
const psqlQuery = async function (query, paramsValueArray) {
  try {
    const scope = connectionScope.getStore();
    const executor = scope?.active ? scope.connection : dbPool;
    const result = await executor.query(query, paramsValueArray);
    if (result.length > 0) return [];   // multi-statement result
    return result.rows;
  } catch (err) {
    logger.error(`err ${getSafeErrorMessage(err)}`);
    return { errMessage: err };         // does NOT throw
  }
};
```

**The most important thing to remember:** `psqlQuery` **returns `{ errMessage }` on failure instead of throwing**. A `try/catch` around it will not catch a SQL error. Check the result instead:

```js
const rows = await psqlQuery(QUERY, [companyIds]);
if (rows?.errMessage) {
  logger.error(`Lookup failed: ${getSafeErrorMessage(rows.errMessage)}`);
  return { status: RESPONSE_CODE.INTERNAL_SERVER_ERROR, message: ERROR_MESSAGE.ERROR, success: false };
}
```

### Transactions

If you need `BEGIN` / `COMMIT` across several `psqlQuery` calls, wrap them in `withSingleConnection(async () => { ... })`. That keeps every call on the same pooled connection.

### Connection pool

[`config/dbsetup.js`](../config/dbsetup.js) builds a `pg` `Pool`.

```mermaid
flowchart LR
    A{"DB_VENDOR_TYPE == AWS-RDS?"} -->|yes| B["User from Secrets Manager or Vault<br/>password = function, re-fetched at most every 60 s<br/>(supports password rotation)"]
    A -->|no| C["User and password from .env<br/>DB_IDENK / DB_IDENS"]
    B --> P["new Pool(max = DB_MAX_POOL_SIZE)"]
    C --> P
    P --> V["verifiedPool: probe connect,<br/>attach idle 'error' handler"]
```

### SQL conventions

- Use only `$1, $2, ...` placeholders. Never concatenate user input into SQL.
- The schema is `bluadmin`.
- Upper-case quoted column aliases, because clients expect that casing: `ci_id as "CI_ID"`.
- Write **one static, fully literal SQL string per INSERT**. Do not build table or column names with template literals, even from constants. SAST (CWE-89) flags the pattern itself. You will see this pattern in legacy code such as `createCi`. Do not copy it.

---

## 11. Multi-tenancy (`c2c`)

Every query is scoped to the caller's companies.

```mermaid
flowchart TD
    J["req.decodedJWT"] --> Q{"c2c empty?"}
    Q -->|no| A["companyIds = c2c.split(',')<br/>e.g. '1,2,3' gives [1,2,3]"]
    Q -->|yes| B["companyIds = [company_id]"]
    A --> W["WHERE company_id = ANY($n::int[])<br/>OR company_id = 0"]
    B --> W
    R{"role_id includes 69<br/>(system user)?"} -->|yes| X["req.c2c_check = false<br/>handlers may skip scoping"]
```

- `c2c` means "company to company": the list of companies this user may see.
- `company_id = 0` means global or system rows, which every tenant sees.
- Row-level authorization for config items (which rows and which columns a user may see) is handled by [`shared/helper/authz/authzBuilder.js`](../shared/helper/authz/authzBuilder.js) (v1) and [`authz-query-builder-v2.js`](../shared/helper/authz/authz-query-builder-v2.js) (v2). They turn rule JSON into Sequelize `Op` trees plus an `allowedAttributes` whitelist.

When you write tests, cover all three branches: a `c2c` list, an empty `c2c` that falls back to `company_id`, and role 69.

---

## 12. Core business flow: creating a Configuration Item

`POST /cmdb/api/config_items` → `fetchStatusDataMiddleware` → `createCi` in [`routes/api/configItems/create.js`](../routes/api/configItems/create.js).

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant SM as SEC_MIDDLEWARE
    participant FS as fetchStatusDataMiddleware
    participant H as createCi
    participant F as Foundation
    participant DB as PostgreSQL
    participant Hub as Hub / downstream

    C->>SM: POST /cmdb/api/config_items { ci_name, class_id, status, sub_status, ... }
    SM->>FS: next()
    FS->>F: GET company_menulist (Status, Sub Status)
    F-->>FS: menus
    FS->>H: req.status = [{status_id, sub_status: [...]}]
    alt body has barcodes
        H->>H: processBarcodes(): bulk create, return success/error counts
    else normal create
        H->>H: dates to epoch, pick allowed fields,<br/>prepareCreateCiBody (company checks against c2c)
        H->>H: sub_status missing? return 400 SUBSTATUS_MANDATORY
        H->>DB: duplicate check (name + company + serial number)
        alt duplicate found
            H-->>C: 201 or 400 with upsert_status: false and reason
        else new CI
            H->>DB: INSERT INTO config_items ... RETURNING ci_id
            H->>DB: UPDATE ci_code (prefix + id), is_external
            H->>H: convert epochs to the user's date format and time zone
            H->>Hub: publishCreatedCiToHub(envelope)
            H-->>C: 200 with the created CI and upsert_status: true
        end
    end
```

Updates (`PATCH /config_items/:id` in [`update.js`](../routes/api/configItems/update.js)) follow a similar path: Foundation statuses, validation, SQL update, then downstream publish. Database triggers on CI changes also fire `pg_notify`, which feeds the listeners in the next section.

---

## 13. Asynchronous processing and eventing

Several background workers run **inside the same Node process** as the HTTP server. Most are behind feature flags.

```mermaid
flowchart LR
    subgraph PG["PostgreSQL"]
        OB[("xsm_outbox_event_registry")]
        KE[("kafka_events")]
        STG[("cmdb_staging")]
        CI[("config_items")]
    end

    subgraph Proc["CMDB Node process"]
        OL["Outbox listener<br/>+ fallback poller"]
        KC["Kafka consumer"]
        RS["Kafka retry sweeper"]
        NL["CI notification listener"]
        SL["Staging listener"]
        AV["Asset verification poller"]
    end

    K[["Kafka"]]

    OB -.->|"NOTIFY outbox_event_created"| OL
    OL -->|"publish"| K
    OL -->|"status SENT / FAILED"| OB
    K -->|"consume"| KC
    KC -->|"log every CI / GROUP message"| KE
    KC -->|"apply change"| CI
    KE -->|"due rows"| RS
    RS -->|"re-produce / retry topic / dead topic"| K
    CI -.->|"NOTIFY ci-notification-channel"| NL
    STG -.->|"NOTIFY cmdb_staging_queue"| SL
    SL -->|"create / update CIs"| CI
```

### 13.1 Outbox to Kafka (`KAFKA_DLM_OUTBOUND_ENABLER=TRUE`)

Files: [`shared/helper/outbound/`](../shared/helper/outbound). This is the **transactional outbox pattern**. When a row is inserted into `xsm_outbox_event_registry`, the trigger function `bluadmin.notify_outbox_event_created()` (defined in [`ddl/cmdb_ddl_28_3.sql`](../resources/db/changelog/ddl/cmdb_ddl_28_3.sql)) sends `NOTIFY outbox_event_created` with the event ID. The app then publishes that row to Kafka. Because the event is first stored in the database, it is not lost if Kafka or the listener is down: the fallback poller picks it up later.

```mermaid
sequenceDiagram
    participant W as Data change
    participant OB as xsm_outbox_event_registry
    participant L as outboxEventListener (pg-listen)
    participant P as Fallback poller (every OUTBOX_POLL_INTERVAL_MS, default 60 s)
    participant X as processOutboxRecord
    participant K as Kafka

    W->>OB: INSERT row (status NEW)
    OB-->>L: trigger: NOTIFY outbox_event_created { outboxEventId }
    L->>OB: CLAIM_AND_FETCH_OUTBOX_RECORD (atomic claim, set PROCESSING)
    alt 0 rows returned
        L->>L: already claimed by the poller, skip
    else claimed
        L->>X: processOutboxRecord(row)
    end
    P->>OB: claim NEW rows missed while the listener was down
    P->>X: processOutboxRecord(row)
    X->>X: resolve topic / module / consumer<br/>enrich with parent row<br/>build validated envelope
    X->>K: produce(envelope, topic, key)
    alt success
        X->>OB: status SENT
    else any error
        X->>OB: status FAILED + last_error
    end
```

```mermaid
stateDiagram-v2
    [*] --> NEW: trigger inserts row
    NEW --> PROCESSING: claimed by listener or poller
    PROCESSING --> SENT: published to Kafka
    PROCESSING --> FAILED: error (message stored)
```

Dependencies (logger, `psqlQuery`, Kafka producer) are injected through [`outboundContext.js`](../shared/helper/outbound/outboundContext.js) (`createDefaultOutboundContext` / `setOutboundContext`), so the processors can be unit-tested without real infrastructure.

### 13.2 Kafka consumer (`KAFKA_CONSUMER_ENABLER=TRUE`)

[`config/kafkaConfig.js`](../config/kafkaConfig.js) fetches the Kafka credentials, creates the client, then starts the consumer ([`kafkaConsumer.js`](../shared/helper/kafkaEvents/kafkaConsumer.js)) and the retry sweeper.

The consumer subscribes to four topics from env vars: `UPDATE_GROUP_TOPIC`, `RETRY_TOPIC_NAME`, `CI_CREATE_TOPIC` and `CI_UPDATE_TOPIC`. It routes each message by `moduleName` / `subModule`:

```mermaid
flowchart TD
    M(["Kafka message"]) --> P{"Valid JSON object?"}
    P -->|no| SKIP["Log and skip"]
    P -->|yes| LOG{"moduleName CI or GROUP?"}
    LOG -->|yes| INS["insertKafkaEvents:<br/>persist to kafka_events"]
    LOG --> R
    INS --> R{"Route"}
    R -->|"CI, normal sub-module"| A["kafkaHandlerCallForAPI<br/>create / update CI"]
    R -->|"CI + ATTACHMENT"| B["kafkaHandlerCallForAttachment"]
    R -->|"GROUP"| G["updateGroupInConfigItems"]
    R -->|"sub-module RELATIONSHIP..."| RL["handleRelationshipInbound"]
    R -->|"CI + WORKNOTE"| W["kafkaHandlerCallForWorkNote"]
    A --> OK
    B --> OK["mark SUCCESS"]
    G --> OK
    RL --> OK
    W --> OK
    A -.->|error| PEN["mark PENDING + reason"]
    B -.->|error| PEN
    G -.->|error| PEN
    RL -.->|error| PEN
    W -.->|error| PEN
```

The consumer is built to stay healthy. A handler that runs longer than `KAFKA_MESSAGE_TIMEOUT_MS` (default 25 s, below the 30 s session timeout) is timed out, so the broker does not evict the member. If the consumer crashes, it re-initializes itself after 10 s.

### 13.3 Kafka retry sweeper (`kafka_events` table)

Every produce and consume is stored in `kafka_events`. [`kafkaRetrySweeper.js`](../shared/helper/kafkaEvents/kafkaRetrySweeper.js) runs every `KAFKA_RETRY_POLL_INTERVAL_MS`. It claims due rows with `FOR UPDATE SKIP LOCKED`, which makes it safe with several pods.

```mermaid
stateDiagram-v2
    [*] --> RECEIVED: consumed message stored
    RECEIVED --> SUCCESS: handler ok
    RECEIVED --> PENDING: handler failed
    RECEIVED --> RETRY_QUEUED: stuck over 15 min, sweeper re-sends
    [*] --> PRODUCE_FAILED: produce failed
    PENDING --> RETRY_QUEUED: sweeper re-sends to RETRY_TOPIC_NAME
    RETRY_QUEUED --> RECEIVED: consumed again
    PRODUCE_FAILED --> SENT: sweeper re-produces
    PENDING --> DEAD: retry_count >= MAX_RETRY_ATTEMPTS<br/>(sent to CI_FAILED_TOPIC + CI_DISCARDED_TOPIC)
    PRODUCE_FAILED --> DEAD: retry_count >= MAX_RETRY_ATTEMPTS
```

If a retry attempt itself fails, the next try is delayed by `min(30 s × 2^retryCount, 3600 s)` (exponential backoff).

### 13.4 PostgreSQL LISTEN/NOTIFY listeners

Both are required at the top of `app.js` and **start as soon as the module loads** (there is no feature flag on the listener itself).

| Listener | Channel | What it does |
|---|---|---|
| [`config/notificationListener.js`](../config/notificationListener.js) | `ci-notification-channel` | Runs the asset-verification step (`handleCiAssigned`). Sends HAM notifications when `HAM_NOTIFICATION_ENABLER=TRUE`. |
| [`config/cmdbStagingListener.js`](../config/cmdbStagingListener.js) | `cmdb_staging_queue` | Receives `{ batch_id, tenant_id, total_rows }` and processes the whole staging batch (`processStagingBatch`): imports and discovery data become CIs and relationships. |

If the subscriber connection hits a fatal error, the listener calls `process.exit(1)` and Kubernetes restarts the pod.

### 13.5 Other scheduled work

- **Asset verification poller**: [`services/assetVerificationPoller.js`](../services/assetVerificationPoller.js), enabled by `ASSET_VERIFICATION_JOB_ENABLER=TRUE`.
- **Kubernetes CronJob**: [`cmdb-helm/templates/cronJob-updateStatusId-cmdb.yml`](../cmdb-helm/templates/cronJob-updateStatusId-cmdb.yml). On the `CRONJOBUPDATESTATUSIDCMDB` schedule, it fetches the app token from Vault or Secrets Manager, then calls `GET ${CMDB_URL}/api/cron/updatecistatus`.
- `config/schedulers.js` and `schedulersContract.js` exist, but nothing in `app.js` requires them, so they do not run.

---

## 14. GraphQL

Served at `POST /cmdb/api/graphql` (GraphiQL is disabled). It sits behind `SEC_MIDDLEWARE` like any REST route.

- [`graphql/schema.js`](../graphql/schema.js): `getConfigItems(limit, offset)` and `getConfigItem(ci_id)`.
- [`graphql/webhookSchema.js`](../graphql/webhookSchema.js): mutation `webhookPatchPayload(input)` for patch data.

The two schemas are merged with `@graphql-tools/merge`. Resolvers call `psqlQuery` directly.

```graphql
query {
  getConfigItem(ci_id: 123) { ci_id ci_name }
}
```

(Illustrative only. Check `schema.js` for the real field list.)

---

## 15. Configuration, secrets and feature flags

- Config comes from environment variables. Locally that is a `.env` file, which is **gitignored and not in the repo**. Ask a teammate for the dev template, and never commit it.
- In Kubernetes, values come from `cmdb-helm/values-env-<env>.yaml` through a ConfigMap.
- Prefer [`config/environmentConfig.js`](../config/environmentConfig.js) over reading `process.env` directly in new code.
- **Secrets** come from AWS Secrets Manager, or from OpenBao/Vault when `VAULT_ENABLER=TRUE` ([`config/openBaoVaultManager.js`](../config/openBaoVaultManager.js)).
- **Object storage** is MinIO when `STORAGE_TYPE=MINIO` ([`config/minioManager.js`](../config/minioManager.js)), otherwise S3.

Most important flags (all compared case-insensitively as `"TRUE"`):

| Flag | Turns on |
|---|---|
| `KAFKA_CONSUMER_ENABLER` | Kafka consumer + retry sweeper |
| `KAFKA_DLM_OUTBOUND_ENABLER` | Outbox listener + poller |
| `ASSET_VERIFICATION_JOB_ENABLER` | Asset verification poller |
| `HAM_NOTIFICATION_ENABLER` | HAM notifications from the CI listener |
| `SANITIZE_ENABLER` | `SANITIZE_DATA` checks |
| `AUTHZ_REDIS_ENABLED` | Authz filter lookup from Redis |
| `IMPORT_DATA` | `/cmdb/api/importData` routes (**required**, crashes if unset) |
| `AUTO_PURCHASE_ORDER_ENABLER` | `/cmdb/api/autoPurchaseOrder` routes |
| `ELASTIC_APM_ENABLED` | Elastic APM (**required**, crashes if unset) |
| `OTEL_ENABLER` | OpenTelemetry |
| `MEMORY_GUARD_ENABLED` | Load shedding (on unless `false`) |
| `APP_ENV=DEV` | Swagger UI at `/cmdb/swagger-ui/index.html` |
| `CORS_ORIGIN_REQUIRED` / `CORS_ALLOWED_ORIGINS` | CORS policy |

---

## 16. Database migrations (Liquibase)

```mermaid
flowchart LR
    Dev["Edit resources/db/changelog/<br/>ddl/... and dml/... SQL"] --> Img["DockerfileLB2 builds<br/>the *_lb image"]
    Img --> Init["Pod init container lb-migrate<br/>runs migrate.sh"]
    Init --> CC["liquibase clear-checksums"]
    CC --> UP["liquibase update"]
    UP --> DB[("PostgreSQL")]
    DB --> App["App container starts"]
```

How to add a change:

1. Open [`db.changelog-master.xml`](../resources/db/changelog/db.changelog-master.xml) and find the **latest DDL/DML pair** near the end. File names are not strictly in order (for example `cmdb_ddl_28_0_HF1_...` comes after `29_1`), so read the list, not just the highest number.
2. **Append** a new `-- changeset cmdb:<next number>` block to that pair. Do not create a new file pair unless you have been told to start a new version.
3. Write idempotent SQL (`CREATE TABLE IF NOT EXISTS`, `ON CONFLICT DO NOTHING`, and so on). `migrate.sh` clears checksums before every run, so editing an already-applied changeset does **not** re-run it.
4. A new route needs a `bluadmin.permissionmatrix` row in the DML file (see [section 6](#6-authentication-and-authorization-sec_middleware)).

Example shape (illustrative, check the real columns of `permissionmatrix` before you use it):

```sql
-- changeset cmdb:<n>
INSERT INTO bluadmin.permissionmatrix (role_id, regex, http_get, http_post, http_patch, http_delete)
SELECT <ROLE_ID>, '^/my-resource/\d+$', 1, 0, 0, 0
WHERE NOT EXISTS (SELECT 1 FROM bluadmin.permissionmatrix WHERE regex = '^/my-resource/\d+$' AND role_id = <ROLE_ID>);
```

---

## 17. Build, CI/CD and deployment

Stages in the [`Jenkinsfile`](../Jenkinsfile):

```mermaid
flowchart LR
    A[config] --> B[Mend Scan]
    B --> C["Unit Tests & Coverage"]
    C --> D[SonarQube Analysis]
    D --> E[Quality Gate]
    E --> F[SAST Scan]
    F --> G["package<br/>(app + _lb images)"]
    G --> H[Sign Image]
    H --> I[Verify Image Signature]
    I --> J[Assume EKS Role]
    J --> K[Setup Kubeconfig]
    K --> L[Create helm pkg]
    L --> M[Upload to S3]
    M --> N[helm deploy]
    N --> O[Wait for Pod Readiness]
    O --> P[Trigger API Testing]
```

There is also a `compare-bom` check (`node compare-bom.js`) that compares dependency versions against the XSM BOM.

**Helm chart** ([`cmdb-helm/`](../cmdb-helm)):

| Template | Purpose |
|---|---|
| `deployment.yaml` | Pod: init containers (`openbao-secret`, `lb-migrate`), the app container, optional `tbs-helm` sidecar |
| `configmap.yaml` | Env vars from `values-env-<env>.yaml` |
| `service.yaml`, `ingress.yaml` | Networking |
| `podautoscaler.yaml` | HPA |
| `cronJob-updateStatusId-cmdb.yml` | The status-update CronJob |

Environments: `dev`, `test`, `postgresqa`, `qaasperformance`, `sxperf`. Each has a `values-deployment-*.yaml` and a `values-env-*.yaml` file.

The readiness probe calls `/cmdb/api/readiness`. It returns 200 only when the storage bucket, the database (`SELECT 1` with a 2 s timeout) and pre-signed URL generation are all `UP`.

---

## 18. Your daily developer workflow

```mermaid
flowchart TD
    A["git checkout dev && git pull"] --> B["git checkout -b XSM-12345_short-desc"]
    B --> C["git branch --set-upstream-to=origin/dev"]
    C --> D["Code + unit tests"]
    D --> E["npx jest path/to/test.js"]
    E --> F["Lint only touched files"]
    F --> G["git commit -m 'XSM-12345 ...at least 50 chars...'"]
    G -->|"pre-commit: branch name + npm run lint<br/>commit-msg: ticket prefix + length"| H["git push"]
    H -->|"pre-push: test:coverage, 70% gate"| I["Open MR, target = dev"]
```

Commands:

```powershell
npm install
```

```powershell
npm start
```

```powershell
npm test
```

```powershell
npx jest __test__/services/classes.test.js
```

```powershell
npm run test:coverage
```

```powershell
git diff --name-only --diff-filter=ACMR dev...HEAD -- "*.js" "*.mjs" | ForEach-Object { npx eslint $_ }
```

Key rules:

- **`dev` is the base branch** for branches, diffs and merge requests. `master` only tracks production. Because `origin/HEAD` points to `master`, set your upstream to `origin/dev`, or your diffs will show about 150 unrelated files.
- **Branch names** must match `XSM-<num>` or `DV-<num>` (optional `_suffix`). **Commit messages** must start with the ticket ID and be at least 50 characters.
- The repo-wide `npm run lint` currently fails on old legacy errors. Your **touched files must have 0 ESLint errors**. Do not mass-fix legacy files.
- Coverage is measured on `controllers/**` and `services/**`, with a 70% threshold.
- Before you write any test, read [`.claude/unit-test-instructions.md`](../.claude/unit-test-instructions.md).
- Swagger: run `node swagger.js` to regenerate `swagger-output.json`. Browse it at `/cmdb/swagger-ui/index.html` when `APP_ENV=DEV`.

---

## 19. Recipe: adding a new endpoint

Example: `GET /cmdb/api/widgets/:id`.

```mermaid
flowchart LR
    A["1. models/widgets.js<br/>static SQL"] --> B["2. services/widgets.js<br/>validate + tenancy"]
    B --> C["3. controllers/widgets.js<br/>sendResponse"]
    C --> D["4. routes/api/widgets.js<br/>router"]
    D --> E["5. app.js<br/>app.use('/cmdb/api/widgets', ...)"]
    E --> F["6. DML changeset<br/>permissionmatrix row"]
    F --> G["7. Tests for service + controller"]
    G --> H["8. Lint touched files<br/>+ node swagger.js"]
```

Skeleton (each new file also starts with the HCL "Licensed Materials" header, copied from a neighbouring file):

```js
// models/widgets.js
const { psqlQuery } = require("../config/functions.js");

const getWidgetById = async ({ widgetId, companyIds }) =>
  psqlQuery(
    `select widget_id as "WIDGET_ID", widget_name as "WIDGET_NAME"
     from bluadmin.widgets
     where widget_id = $1 and (company_id = ANY($2::int[]) OR company_id = 0)`,
    [widgetId, companyIds]
  );

module.exports = { getWidgetById };
```

```js
// services/widgets.js
const widgetsModel = require("../models/widgets");
const { RESPONSE_CODE } = require("../utils/responseCodeConstants");
const { MESSAGE_CONSTANTS } = require("../utils/messageConstants");

const resolveCompanyIds = jwt => {
  const c2c = jwt.c2c == null || jwt.c2c === "" ? jwt.company_id : jwt.c2c;
  return String(c2c).split(",").map(id => id.trim());
};

exports.getWidgetById = async ({ jwt, params }) => {
  const widgetId = Number(params.id);
  if (!Number.isInteger(widgetId) || widgetId < 0) {
    return { status: RESPONSE_CODE.BAD_REQUEST, message: MESSAGE_CONSTANTS.<YOUR_CONSTANT>, success: false };
  }
  const rows = await widgetsModel.getWidgetById({ widgetId, companyIds: resolveCompanyIds(jwt) });
  if (rows?.errMessage) {
    return { status: RESPONSE_CODE.INTERNAL_SERVER_ERROR, message: MESSAGE_CONSTANTS.<YOUR_CONSTANT>, success: false };
  }
  return rows;
};
```

```js
// controllers/widgets.js
exports.getWidgetById = async (req, res) => {
  try {
    const data = await widgetsService.getWidgetById({ jwt: req.decodedJWT, params: req.params });
    if (data?.success === false) return sendResponse(res, data);
    return sendResponse(res, { status: RESPONSE_CODE.OK, data });
  } catch (error) {
    logger.error(`Error is ${getSafeErrorMessage(error)}`);
    return sendResponse(res, { status: RESPONSE_CODE.BAD_REQUEST, message: ERROR_MESSAGE.ERROR, success: false });
  }
};
```

```js
// routes/api/widgets.js
const router = require("express").Router();
const { SANITIZE_DATA } = require("../../config/middleware.js");
const widgetsController = require("../../controllers/widgets");

router.get("/:id", SANITIZE_DATA, widgetsController.getWidgetById);

module.exports = router;
```

`widgets`, `<YOUR_CONSTANT>` and `<ROLE_ID>` are placeholders. Add the message constants you need to `utils/messageConstants.js`.

---

## 20. Gotchas

| Symptom | Likely cause | Fix |
|---|---|---|
| New route always returns **401** with a valid token | No `permissionmatrix` row for the path, method and role | Add a DML changeset. Wait up to 60 s for the permission cache. |
| A SQL error is silently ignored | `psqlQuery` returns `{errMessage}` instead of throwing | Check `result?.errMessage` |
| App crashes at startup with `Cannot read properties of undefined (reading 'toLowerCase')` | `ELASTIC_APM_ENABLED` or `IMPORT_DATA` missing in `.env` | Set them, for example to `false` |
| Request returns 400 "Error Occurred ..." | Missing `x-user-payload` header, or Foundation `user-auth-claims` unreachable | Send both headers, and check `FOUNDATION_BASE_URL` |
| 403 "Origin ... not allowed by CORS" locally | `CORS_ORIGIN_REQUIRED=true` and no or unknown `Origin` | Add your origin to `CORS_ALLOWED_ORIGINS`, or set `CORS_ORIGIN_REQUIRED=false` locally |
| 503 with `Retry-After` | Memory guard: heap above `MEMORY_GUARD_HEAP_RATIO` (0.85) | Investigate memory; large payloads are a common cause |
| UI breaks after your change | Response shape changed (`flag`, alias casing) | Keep the same `sendResponse` options and `"UPPER_CASE"` aliases |
| Your diff shows about 150 unrelated files | Comparing against `master` | Diff against `dev...HEAD`; set upstream to `origin/dev` |
| Commit rejected | Branch name or message format, or lint | Follow the hook rules in [section 18](#18-your-daily-developer-workflow) |

---

## 21. Where `CLAUDE.md` differs from the code

While writing this guide, I compared [`.claude/CLAUDE.md`](../.claude/CLAUDE.md) with the code on `dev`. These statements no longer match the code. Trust the code, and consider updating `CLAUDE.md`:

| `CLAUDE.md` says | The code does |
|---|---|
| The JWT key is cached in `memory-cache` | A module-level variable (`cachedVerifier`) in `config/middleware.js` caches it |
| `x-user-payload` is decrypted from base64 locally | `minJwtAPIMethod` in `utils/helperUtils.js` calls Foundation `GET /api/user-auth-claims` to get the claims |
| `routes/api/config_items.js` is about 5.7k lines | It is a 72-line router. Handlers live in `routes/api/configItems/` |
| See `docs/kafka-error-handling.md` | That file does not exist (`docs/` was empty) |
| Lint config is `eslint.config.mjs` | The repo has `eslint.config.js` |

---

## 22. Suggested learning path

1. **Day 1. Run it.** Get a `.env` from a teammate, `npm install`, `npm start`, and hit `GET /cmdb` (uptime) and `/cmdb/api/readiness`.
2. **Day 1. Read the request path.** [`app.js`](../app.js), then [`config/middleware.js`](../config/middleware.js), then [`config/responseHandler.js`](../config/responseHandler.js).
3. **Day 2. Learn the current pattern.** Read `classes` across `routes/` → `controllers/` → `services/` → `models/`, then its tests in `__test__/`. Do the same for `tags`.
4. **Day 2. Run the tests.** `npx jest __test__/services/classes.test.js`, then change an assertion and watch it fail.
5. **Day 3. Learn the core domain.** Follow `createCi` and `patchCi` in `routes/api/configItems/`.
6. **Day 4. Learn the async side.** `shared/helper/outbound/`, then `shared/helper/kafkaEvents/`, then the two listeners in `config/`.
7. **Day 5. Learn the ops side.** `resources/db/changelog/`, the `Jenkinsfile` and `cmdb-helm/templates/deployment.yaml`.
8. **First ticket.** Pick something in the current-style modules (`tags`, `classes`, `forecast`) before you work on the large legacy route files.
