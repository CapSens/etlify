# Etlify

> Rails-first, idempotent synchronisation between your ActiveRecord models and your CRM. HubSpot is supported out of the box; other CRMs can be plugged in via adapters.

This gem has been designed by [Capsens, a fintech web and mobile agency based in Paris](https://capsens.eu/).

---

## Why Etlify? (Context & Intended Use)

In internal products, it is common to persist domain data in Rails while also mirroring a subset of it into a CRM for marketing, sales or support workflows. Etlify provides a small, dependable toolkit to **declare** which models are CRM-backed, **serialise** them into CRM payloads, and **synchronise** them in an **idempotent** fashion so repeated calls are safe and efficient.

Etlify sits beside your app; it does **not** try to own your domain or background processing. It integrates naturally with ActiveRecord and ActiveJob so you keep your current architecture and simply “switch on” CRM sync where you need it.

---

## Features at a glance

| Area        | What you get                                                  | Why it helps                                        |
| ----------- | ------------------------------------------------------------- | --------------------------------------------------- |
| DSL         | `include Etlify::Model` + `etlified_with(...)` on your models | Opt-in sync with a single line; clear, local intent |
| Serialisers | A base class to turn a model into a CRM payload               | Keeps mapping logic where it belongs; easy to test  |
| Adapters    | HubSpot, Airtable, Intercom & Zoho CRM adapters included; plug your own | Swap CRMs without touching model code     |
| Idempotence | Stable digest of the last synced payload                      | Avoids redundant API calls; safe to retry           |
| Jobs        | `crm_sync!` enqueues an ActiveJob; batch sync via `BatchSyncJob` | Fits your queue; built-in rate limiting              |
| Delete      | `crm_delete!` to remove a record from the CRM                 | Keeps both sides consistent                         |

---

## Requirements & Compatibility

- **Ruby:** 3.0+
- **Rails:** 6.1+ (ActiveRecord & ActiveJob)
- **Datastore:** A relational database supported by ActiveRecord for storing sync state.
- **Threading/Jobs:** Any ActiveJob backend (Sidekiq, Delayed Job, etc.).

> These ranges reflect typical modern Rails setups. If you run older stacks, test in your environment.

---

## Installation

Add the gem to your application:

```ruby
# Gemfile
gem "etlify"
```

Then install and run the generators:

```bash
bundle install

# Install initializer(s)
bin/rails generate etlify:install

# Install sync-state tables
bin/rails generate etlify:migration CreateCrmSynchronisations
bin/rails generate etlify:migration create_etlify_pending_syncs
bin/rails db:migrate

# Generate a serializer for a model (optional helper)
bin/rails generate etlify:serializer User
# => creates app/serializers/etlify/user_serializer.rb
```

> You may create your own serializer class manually as long as it responds to `#new(record)` and `#as_crm_payload`.

---

## Configuration

Create `config/initializers/etlify.rb`:

```ruby
# config/initializers/etlify.rb
require "etlify"

Etlify.configure do |config|
  Etlify::CRM.register(
    :hubspot,
    adapter: Etlify::Adapters::HubspotV3Adapter.new(
      access_token: ENV["HUBSPOT_PRIVATE_APP_TOKEN"]
    ),
    options: {
      job_class: "Etlify::SyncObjectWorker",
      max_sync_errors: 5
    }
  )
  # will provide DSL below for models
  # hubspot_etlified_with(...)

  # Etlify::CRM.register(
  #   :another_crm, adapter: Etlify::Adapters::AnotherAdapter,
  #   options: { job_class: Etlify::SyncJob }
  # )
  # will provide DSL below for models
  # another_crm_etlified_with(...)

  # @digest_strategy = Etlify::Digest.method(:stable_sha256)
  # @job_queue_name = "low"
end
```

### Disabling a CRM

Each CRM registration accepts an `enabled:` flag (default `true`). When set to
`false`, Etlify behaves as if everything had worked for that CRM but does
nothing: no adapter call, no job enqueued, no write to `crm_synchronisations`.
This is handy in development or test environments where you do not want to
touch the real CRM.

```ruby
Etlify::CRM.register(
  :hubspot,
  adapter: Etlify::Adapters::HubspotV3Adapter.new(
    access_token: ENV["HUBSPOT_PRIVATE_APP_TOKEN"]
  ),
  enabled: Rails.env.production? || Rails.env.staging?,
  options: { job_class: Etlify::SyncJob }
)

Etlify::CRM.register(
  :another_crm,
  adapter: AnotherAdapter.new,
  # enabled: true  # default
)
```

Behavior when a CRM is disabled:

- `record.hubspot_sync!` and `record.hubspot_delete!` return `true` (truthy, as
  if everything had succeeded) without enqueuing any job.
- Internal `Etlify::Synchronizer.call` / `Etlify::Deleter.call` return the
  symbol `:disabled` (useful for logging and batch statistics).
- `Etlify::StaleRecords::BatchSync` silently skips the disabled CRM and still
  processes the enabled ones.

### Declaring a CRM-synced model

```ruby
# app/models/user.rb
class User < ApplicationRecord
  include Etlify::Model

  has_many :investments, dependent: :destroy

  hubspot_etlified_with(
    serializer: UserSerializer,
    crm_object_type: "contacts",
    # How to find the record on the CRM side: a unique CRM property and how
    # to resolve its value from the record (method symbol or proc).
    match_by: {property: :email, value: :email},
    # Only sync when an email exists
    sync_if: ->(user) { user.email.present? },
    # useful if your object serialization includes dependencies
    dependencies: [:investments],
    # buffer sync until these associations have a crm_id
    sync_dependencies: [:users_profile]
  )
end
```

#### Matching vs payload: `match_by`

`match_by` fully decouples **matching** (how Etlify finds the CRM record)
from the **payload** (what the serializer syncs):

- `property`: the unique CRM property used to match (e.g. `:email` for
  HubSpot contacts, a merge field for Airtable).
- `value`: how to resolve the value from the record — a method name Symbol
  (`value: :email`) or a Proc (`value: ->(user) { user.email }`).

The serializer payload is synced **as-is**. The matching property is only
written at **creation** time (when the payload does not already include it).
It is **never** written on an existing record unless the serializer
explicitly includes it in the payload. This gives you the choice:

- Keep the property in the serializer → it is synced like any other field.
- Leave it out of the serializer → it is only used to match, and only set
  at creation. For HubSpot contacts matched by email, this prevents
  overwriting a contact's primary email when the platform email is one of
  its secondary emails (`hs_additional_emails`).

Once a record has a `crm_id`, updates go through it directly and the
matching value is not needed anymore (it may resolve blank). When a record
has **no** `crm_id` yet and its matching value resolves blank, the sync
fails explicitly (`:error` + `error_count` bump) instead of guessing.

#### Restricting the Finder scope with `stale_scope`

By default, the `StaleRecords::Finder` scans **all** records of an etlified model.
If only a subset of records should ever be synced (e.g. only `marketplace` operations),
you can pass a `stale_scope` lambda that returns an ActiveRecord scope:

```ruby
class Trading::Operation < ApplicationRecord
  include Etlify::Model

  scope :marketplace, -> { where(category: "marketplace") }

  hubspot_etlified_with(
    serializer: TradingOperationSerializer,
    crm_object_type: "deals",
    match_by: {property: :id, value: :id},
    sync_if: ->(op) { op.marketplace? },
    stale_scope: -> { marketplace }
  )
end
```

#### Limiting automatic retries with `max_sync_errors`

When a record fails to sync repeatedly (CRM misconfigured, server error, etc.),
Etlify increments an `error_count` on its `CrmSynchronisation` row. Once the
count reaches the configured limit, the record is **excluded** from
`StaleRecords::Finder` automatic retries. `Etlify::RateLimited` is never
counted: `Etlify::Synchronizer.call` returns `:rate_limited` and the job retries
later (`SyncJob` through `retry_on`, `BatchSyncJob` by re-enqueuing the
remaining records).

The default limit is **3**. You can change it globally or per CRM:

```ruby
# Global default (config/initializers/etlify.rb)
Etlify.configure do |config|
  config.max_sync_errors = 10
end

# Per-CRM override (takes precedence over global)
Etlify::CRM.register(
  :hubspot,
  adapter: Etlify::Adapters::HubspotV3Adapter.new(
    access_token: ENV["HUBSPOT_PRIVATE_APP_TOKEN"]
  ),
  options: { max_sync_errors: 5 }
)
```

To re-enable sync after fixing the root cause:

```ruby
sync_line = CrmSynchronisation.find_by(
  resource: user, crm_name: "hubspot"
)
sync_line.reset_error_count!
```

> **Upgrading?** Run `rails g etlify:add_error_count && rails db:migrate`
> to add the `error_count` column.

---

#### Ordering sync with `sync_dependencies`

When a model's CRM payload references another model's `crm_id` (e.g. an Airtable record ID), that dependency must be synced **first**. The `sync_dependencies` option handles this automatically:

```ruby
class Trading::Operation < ApplicationRecord
  include Etlify::Model

  has_one :buyer_profile, through: :buyer, source: :profile

  airtable_etlified_with(
    serializer: TradingOperationSerializer,
    crm_object_type: "deals",
    match_by: {property: :id, value: :id},
    sync_dependencies: [:buyer_profile]
  )
end
```

**How it works:**

1. Before syncing, Etlify checks each `sync_dependency` association for a `crm_id`. It first looks in the `CrmSynchronisation` table (etlified models), then falls back to a direct `#{crm_name}_id` column on the model (legacy models, e.g. `airtable_id`).
2. If any dependency is missing a `crm_id`, the sync is **buffered**: an `Etlify::PendingSync` row is created and the dependency is enqueued for sync. The method returns `:buffered`.
3. Once the dependency is successfully synced (`:synced`), Etlify **flushes** all its pending dependents by re-enqueuing them via `crm_sync!`.

> **Note:** This requires the `etlify_pending_syncs` table. Run `rails g etlify:migration create_etlify_pending_syncs && rails db:migrate` if you haven't already.

### Writing a serializer

```ruby
# app/serializers/etlify/user_serializer.rb
class UserSerializer
  attr_accessor :user

  # your serializer must implement #intiialize(object) #and as_crm_payload
  def initialize(user)
    @user = user
  end

  # Must return a Hash that matches your CRM field names
  def as_crm_payload # or #to_h
    {
      email: user.email,
      firstname: user.first_name,
      lastname: user.last_name
    }
  end
end
```

---

## Usage

### Synchronise a single record

```ruby
user = User.find(1)

# Async by default (enqueues an Etlify::SyncJob by default)
# The job class can be overriden when registering the CRM
user.hubspot_sync! # or user.#{registered_crm_name}_sync!

# Run inline (no job)
user.crm_sync!(async: false)
```

### Delete a record from the CRM

```ruby
# Inline delete (not enqueued)
user.hubspot_delete! # or user.#{registered_crm_name}_delete!
```

### Custom serializer example

```ruby
# app/serializers/etlify/company_serializer.rb
class CompanySerializer
  attr_accessor :company

  def initialize(company)
    @company = company
  end

  # Keep serialisation small and predictable
  def as_crm_payload
    {
      name: company.name,
      domain: company.domain,
      hs_lead_status: company.lead_status
    }
  end
end
```

---

## Batch synchronisation

Beyond single-record sync, Etlify provides a **batch resynchronisation API** that targets **all “stale” records** (those whose data has changed since the last CRM sync). This is useful for:

- recovering from CRM or worker outages,
- triggering periodic re-syncs (cron jobs),
- testing/debugging your serialization logic on a controlled dataset.

### API

```ruby
# Enqueue (default): one BatchSyncJob per CRM and per batch_size slice
Etlify::StaleRecords::BatchSync.call

# Restrict to specific models
Etlify::StaleRecords::BatchSync.call(models: [User, Company])

# Restrict to a specific CRM
Etlify::StaleRecords::BatchSync.call(crm_name: :hubspot)

# Or both
Etlify::StaleRecords::BatchSync.call(
  crm_name: :hubspot,
  models: [User, Company]
)

# Run inline (no jobs), useful for scripts/maintenance or testing
Etlify::StaleRecords::BatchSync.call(async: false)

# Adjust SQL batch size (number of IDs per batch)
Etlify::StaleRecords::BatchSync.call(batch_size: 1_000)

# Only look at what changed since the previous pass (see below)
Etlify::StaleRecords::BatchSync.call(crm_name: :hubspot, incremental: true)
```

**Return value**
The method returns a stats Hash:

```ruby
{
  total:     Integer,              # number of records processed (or counted)
  per_model: { “User” => 42, ...}, # per-model breakdown
  errors:    Integer,              # number of errors in async:false mode
  since:     Time or nil           # lower bound of an incremental pass, nil for a full pass
}
```

### How it works

- `Etlify::StaleRecords::Finder` scans all **etlified models**
  (those that called `#{crm_name}_etlified_with`) and builds, for each,
  a **SQL relation selecting only the PKs** of stale records.
- A record is considered stale if:
  - it **has no** `crm_synchronisation` row, **or**
  - its `last_synced_at` is **older** than the **max** `updated_at` among:
    - its own row,
    - and its declared dependencies (via `dependencies:` in `etlified_with`,
      supporting `belongs_to`, `has_one`, `has_many`, `has_* :through`,
      and polymorphic `belongs_to`).
- `Etlify::StaleRecords::BatchSync` then iterates **by ID batches**:
  - in **async: true** mode (default): collects all stale record IDs and
    enqueues **one `BatchSyncJob` per CRM and per `batch_size` slice** of
    pairs. Each job processes its own slice, respecting the configured rate
    limit, so a failure (e.g. a `Net::ReadTimeout`) is bounded to one slice
    instead of the full stale population. `stats[:total]` counts what was
    discovered; chunks dropped by the enqueue-time dedup lock are reported
    in `stats[:skipped_chunks]`;
  - in **async: false** mode: load each record and pass it to
    `Etlify::Synchronizer.call(record)` **inline**
    (errors are logged and counted without interrupting the batch).

> Individual `model.crm_sync!` calls still use `SyncJob` (one job per record)
> for immediate, on-demand sync. `BatchSyncJob` is used only by `BatchSync`.

### Incremental passes

A full pass tests every row of every etlified table, so its cost grows with
the tables, not with what changed. With `incremental: true`, a pass only
tests the records that may have become stale since the **previous pass over
the same `crm_name` and `models`**:

- records never synced, or synced without a `last_synced_at`;
- records whose last sync failed (`error_count > 0`), so they keep being retried;
- records changed after the previous pass started, themselves or through a
  declared dependency.

The start of each pass (full or incremental) is kept in
`Etlify.config.cache_store`, and an incremental pass looks back
`BatchSync::INCREMENTAL_OVERLAP` (5 minutes) further, for transactions
committed after that start with an older `updated_at`. Without a recorded
pass, or with a cache store that keeps nothing, the pass is full. An inline
pass (`async: false`) cut short by a rate limit does not record its start.

**Keep a periodic full pass** (e.g. nightly). An incremental pass misses a
record that was already stale before the previous pass and is not in error,
for instance one whose job vanished, or one that entered its `stale_scope`
without changing itself.

```ruby
# Every 5 minutes
Etlify::StaleRecords::BatchSync.call(crm_name: :hubspot, incremental: true)

# Every night
Etlify::StaleRecords::BatchSync.call(crm_name: :hubspot)
```

The changed records are found from each table's changed rows: index the
timestamp column (`updated_at`) of large dependency tables, otherwise each
incremental pass scans them.

### Rate limiting

CRM APIs enforce rate limits (e.g. HubSpot: ~100 requests/10s, Airtable: 5 requests/s). Etlify provides built-in rate limiting at the **adapter level** (per HTTP request), so multi-request operations like search + upsert are correctly throttled.

#### Configuration

```ruby
Etlify::CRM.register(
  :hubspot,
  adapter: Etlify::Adapters::HubspotV3Adapter.new(
    access_token: ENV[“HUBSPOT_PRIVATE_APP_TOKEN”]
  ),
  options: {
    rate_limit: { max_requests: 100, period: 10.seconds },
    max_sync_errors: 5,
  }
)
```

- `max_requests`: maximum number of HTTP requests allowed in the period.
- `period`: time window in seconds.
- `cache`: store backing the **shared bucket**. Defaults to `Etlify.config.cache_store`. Pass `false` to fall back to per-process pacing, or a specific store to isolate the budget.

When `rate_limit` is not configured, no throttling is applied (current behaviour preserved).

#### Shared bucket vs local pacing

The budget is enforced in one of two modes:

| | Shared bucket (default) | Local pacing (`cache: false`) |
|---|---|---|
| Mechanism | atomic counter per fixed window in the cache | `sleep(period / max_requests)` before each call |
| Bounds the rate of | all threads and all processes together | one thread |
| N concurrent workers issue | `max_requests` per period | up to **N × max_requests** per period |

Local pacing was the only mode before `0.14.0`. It paces a single thread correctly, but it holds no shared state: five Sidekiq threads each pacing at 5 requests/s issue 25 requests/s, which is how you collect 429s despite a configured `rate_limit`.

The shared bucket needs a store shared across processes (Redis, Memcached) to bound the **global** rate. With a per-process `MemoryStore` it still bounds each process, which is stricter than local pacing but not global.

Two caveats worth knowing:

- **Fixed window, not sliding.** Calls straddling a window boundary can burst up to `2 × max_requests` within one `period`. Halve `max_requests` if your CRM punishes bursts.
- **Bounded wait.** A call waits at most `RateLimiter::MAX_WINDOW_WAITS` windows for budget, then proceeds paced locally. A limit configured far below the actual workload slows the work down instead of deadlocking a worker thread.

If the store cannot answer (a `NullStore`, a store without `#increment`, or a Redis error swallowed by the cache failsafe), the limiter degrades to local pacing rather than letting the call through unthrottled.

#### How it works

1. At `CRM.register` time, if `rate_limit` is configured and the adapter supports `rate_limiter=`, a `RateLimiter` is **permanently installed** on the adapter. The cache store is resolved once, at that moment, so configure `Etlify.config.cache_store` before registering.
2. Every HTTP request in the adapter calls `rate_limiter.throttle!`, which either claims a slot in the shared bucket (waiting for the next window when the budget is spent) or sleeps the local interval.
3. **All sync paths are throttled**: `BatchSyncJob`, individual `SyncJob`, inline `crm_sync!(async: false)`, and pending sync flushes — they all go through the same adapter.
4. If the CRM returns a **429 (Rate Limited)** response despite throttling, `BatchSyncJob` re-enqueues itself with the **remaining records** after a backoff delay (default: 10 seconds).
5. Bucket keys are namespaced per CRM (`etlify:rate_limit:<crm_name>:<window>`), so two CRMs registered with their own `rate_limit` never draw on the same budget. These keys are independent from the batch-sync lock keys below, even when both use the same store.
6. A cache-based lock deduplicates `BatchSyncJob` enqueues: **discovery** runs (no explicit pairs, e.g. cron-triggered) are limited to **one per CRM** at a time, while **chunk** jobs (explicit pairs) are locked **per content** — independent chunks for the same CRM run in parallel, but identical enqueues (including `RateLimited` re-enqueues) are deduplicated. The dedup requires a cache store shared across processes (e.g. Redis or Memcached): with a per-process `MemoryStore`, jobs enqueued from different processes are not deduplicated.

#### Custom adapter support

To support rate limiting in a custom adapter, add a `rate_limiter=` accessor and call `@rate_limiter&.throttle!` before each HTTP request:

```ruby
class MyCrmAdapter
  attr_accessor :rate_limiter

  private

  def request(method, path, body: nil)
    @rate_limiter&.throttle!
    # ... perform HTTP request
  end
end
```

## Best practices

- **Production**: prefer `async: true` with a **dedicated, low-priority queue**
  via ActiveJob.
- **Rate limits**: configure `rate_limit` per CRM to avoid 429 errors and
  let `BatchSyncJob` handle throttling automatically.
- **Stable payloads**: ensure your serializers produce deterministic Hashes to
  benefit from **idempotence**.
- **Dependencies**: declare `dependencies:` accurately in `etlified_with` so
  indirect changes trigger resyncs.
- **Batch size**: adjust `batch_size` to your DB to balance throughput and memory.

---

## How idempotence works

- Before sending anything to the CRM, Etlify builds the payload via your serializer and computes a **stable digest** (SHA-256 by default) of that payload.
- Etlify stores the **last successful digest** alongside the CRM ID for that record in your application database.
- On subsequent syncs, if the **new digest equals the last stored digest**, Etlify **skips** the remote call and returns `:not_modified`.
- If the digest **differs**, Etlify upserts the record remotely and updates the stored digest.

You can customise the digest strategy:

```ruby
Etlify.config.digest_strategy = lambda do |payload|
  # Always use deterministic JSON generation for hashing
  Digest::SHA256.hexdigest(JSON.dump(payload))
end
```

> Tip: Keep your serializer output **stable** (e.g. avoid unordered hashes or volatile timestamps) so that digests are meaningful.

---

## HubSpot adapter (API v3)

Etlify ships with `Etlify::Adapters::HubspotV3Adapter`. It supports native objects (e.g. **contacts**, **companies**, **deals**) and custom objects by API name.

### Configuration

```ruby
Etlify.configure do |config|
  Etlify::CRM.register(
    :hubspot,
    adapter: Etlify::Adapters::HubspotV3Adapter.new(
      access_token: ENV["HUBSPOT_PRIVATE_APP_TOKEN"]
    ),
    options: {job_class: "Etlify::SyncObjectWorker"}
  )
end
```

### Behaviour

- `object_type`: the target entity, e.g. `"contacts"`, `"companies"`, `"deals"`, or the API name of a custom object.
- `match_property` / `match_value` (mandatory): the unique property and value used to find an existing record (e.g. `"email"` for contacts). For contacts matched by email, the search also covers secondary emails (`hs_additional_emails`).
- If no match is found, the adapter **creates** a new record, setting `match_property` from `match_value` when the payload does not already carry it.
- The payload is synced **as-is**: the matching property is never written on an existing record unless the payload explicitly includes it (this prevents overwriting a contact's primary email when matched through a secondary email).
- `crm_id`: if known, the search is skipped entirely and the record is updated directly.

### Example: Contact upsert

```ruby
class User < ApplicationRecord
  include Etlify::Model

  hubspot_etlified_with(
    serializer: UserSerializer,
    crm_object_type: "contacts",
    match_by: {property: :email, value: :email},
    sync_if: ->(user) { user.email.present? }
  )
end

# Later
user.hubspot_sync! # Adapter performs an upsert
```

### Example: Custom object

```ruby
class Subscription < ApplicationRecord
  include Etlify::Model

  hubspot_etlified_with(
    serializer: SubscriptionSerializer,
    crm_object_type: "p1234567_subscription", # Custom object API name
    match_by: {property: :id, value: :id}
  )
end
```

### Batch operations

The HubSpot adapter provides two additional methods for bulk operations, using HubSpot's native batch endpoints (up to 100 inputs per request, auto-sliced):

```ruby
adapter = Etlify::CRM.registry[:hubspot].adapter

# Batch upsert via HubSpot's native /batch/upsert
# Returns a Hash {input value => hs_object_id}
adapter.batch_upsert!(
  object_type: "contacts",
  inputs: [
    {value: "a@example.com", properties: {firstname: "Alice"}},
    {value: "b@example.com", properties: {firstname: "Bob"}},
  ],
  match_property: "email"
)

# Batch delete (archive) via /batch/archive
# Returns true
adapter.batch_delete!(
  object_type: "contacts",
  crm_ids: ["101", "102", "103"]
)
```

> **Rate limiting:** HubSpot enforces rate limits per private app. Batch operations process up to 100 records per request (vs 1 for single-record calls), significantly reducing the number of API calls.

---

## Airtable adapter (API v0)

Etlify ships with `Etlify::Adapters::AirtableV0Adapter`. It uses `Net::HTTP` (no external dependency) and supports both single-record and batch operations.

### Configuration

```ruby
Etlify.configure do |config|
  Etlify::CRM.register(
    :airtable,
    adapter: Etlify::Adapters::AirtableV0Adapter.new(
      access_token: ENV["AIRTABLE_TOKEN"],
      base_id: ENV["AIRTABLE_BASE_ID"]
    ),
    options: {
      rate_limit: { max_requests: 5, period: 1.second },
    }
  )
end
```

### Behaviour

- `object_type`: the Airtable table ID or name (e.g. `"tblContacts"`, `"Contacts"`).
- `match_property` / `match_value` (mandatory): field name and value used to search for existing records via `filterByFormula`. If a match is found, the record is updated with the payload as-is; otherwise a new record is created with the match field injected when the payload does not carry it.
- `crm_id`: if provided (e.g. `"recXXXXXXXX"`), the adapter skips the search and updates the record directly.

### Example: Contact upsert

```ruby
class User < ApplicationRecord
  include Etlify::Model

  airtable_etlified_with(
    serializer: UserSerializer,
    crm_object_type: "tblContacts",
    match_by: {property: :Email, value: :email},
    sync_if: ->(user) { user.email.present? }
  )
end

# Later
user.airtable_sync!
```

### Batch operations

The Airtable adapter provides two additional methods for bulk operations, using Airtable's native batch endpoints (up to 10 records per request, auto-sliced):

```ruby
adapter = Etlify::CRM.registry[:airtable].adapter

# Batch upsert via Airtable's native performUpsert
# Returns a Hash {input value => record_id}
adapter.batch_upsert!(
  object_type: "tblContacts",
  inputs: [
    {value: "a@example.com", properties: {Name: "Alice"}},
    {value: "b@example.com", properties: {Name: "Bob"}},
  ],
  match_property: "Email"
)

# Batch delete
adapter.batch_delete!(
  object_type: "tblContacts",
  crm_ids: ["recAAA", "recBBB", "recCCC"]
)
```

> **Rate limiting:** Airtable enforces 5 requests/second/base. Batch operations process up to 10 records per request (vs 1 for single-record calls), increasing effective throughput to 50 records/second.

---

## Intercom adapter

Etlify ships with `Etlify::Adapters::IntercomAdapter`. It uses `Net::HTTP` (no external dependency) and targets the Intercom REST API. The adapter is generic on `object_type`: the value declared in `crm_object_type:` is interpolated directly in the URL, so the same adapter handles `"contacts"`, `"companies"`, and any other Intercom resource that exposes the standard `POST /{type}`, `PUT /{type}/{id}`, `DELETE /{type}/{id}`, `POST /{type}/search` quadruplet.

### Configuration

```ruby
Etlify.configure do |config|
  Etlify::CRM.register(
    :intercom,
    adapter: Etlify::Adapters::IntercomAdapter.new(
      access_token: ENV["INTERCOM_ACCESS_TOKEN"],
      region: :eu,          # :us (default), :eu, :au
      api_version: "2.14"   # default
    ),
    options: {
      rate_limit: { max_requests: 1_000, period: 10.seconds },
    }
  )
end
```

### Behaviour

- `object_type`: the Intercom resource (e.g. `"contacts"`, `"companies"`).
- `match_by`: the matching property (e.g. `"external_id"` for contacts, `"company_id"` for companies) is used to find the record via `POST /{object_type}/search` with the query `{field:, operator: "=", value:}`. The payload is synced as-is: the matching property is only written at creation time (when the payload does not already carry it) and never on an existing record.
- `crm_id`: if known (already persisted in `crm_synchronisations`), the adapter skips the search and `PUT`s directly on `/{object_type}/{crm_id}`.
- For contacts matched by `email`, the matching value is lowercased before search, and a payload `email` is lowercased before create/update (parity with the HubSpot adapter).
- Intercom does **not** expose batch endpoints: `batch_upsert!`, `batch_update!` and `batch_delete!` loop sequentially over the single-record calls. The configured `rate_limit` is enforced on every HTTP call, so behaviour stays correct under high volumes.

### Example: contact upsert by external_id

```ruby
class User < ApplicationRecord
  include Etlify::Model

  intercom_etlified_with(
    serializer: UserIntercomSerializer,
    crm_object_type: "contacts",
    match_by: {property: :external_id, value: ->(user) { user.id.to_s }},
    sync_if: ->(user) { user.email.present? }
  )
end

# Later
user.intercom_sync!
```

### Example: company upsert by company_id

```ruby
class Company < ApplicationRecord
  include Etlify::Model

  intercom_etlified_with(
    serializer: CompanyIntercomSerializer,
    crm_object_type: "companies",
    match_by: {property: :company_id, value: ->(company) { company.id.to_s }}
  )
end
```

### Errors

Intercom returns errors as `{"type": "error.list", "errors": [{"code", "message", "field"}, ...]}`. The adapter maps them to the standard Etlify hierarchy:

| HTTP status | Raised class               |
| ----------- | -------------------------- |
| 401, 403    | `Etlify::Unauthorized`     |
| 404         | `Etlify::NotFound`         |
| 409, 422    | `Etlify::ValidationFailed` |
| 429         | `Etlify::RateLimited`      |
| other 4xx/5xx | `Etlify::ApiError`       |
| transport   | `Etlify::TransportError`   |

`delete!` returns `false` on 404 (already-gone) instead of raising, mirroring the HubSpot and Airtable adapters.

---

## Zoho CRM adapter (API v8)

Etlify ships with `Etlify::Adapters::ZohoCrmAdapter`. It uses `Net::HTTP` (no external dependency) and targets the Zoho CRM REST API v8. `crm_object_type:` is the **module API name** (`"Contacts"`, `"Leads"`, `"Accounts"`, or a custom module), and payload keys are **field API names** (`Last_Name`, `Email`, …).

### Configuration

Zoho access tokens expire after one hour, so the adapter is built from a long-lived **refresh token** and obtains access tokens itself. Create a *Self Client* in the [Zoho API Console](https://api-console.zoho.com/), generate a grant token with the `ZohoCRM.modules.ALL` scope, and exchange it once for a refresh token.

```ruby
Etlify.configure do |config|
  Etlify::CRM.register(
    :zoho,
    adapter: Etlify::Adapters::ZohoCrmAdapter.new(
      client_id: ENV["ZOHO_CLIENT_ID"],
      client_secret: ENV["ZOHO_CLIENT_SECRET"],
      refresh_token: ENV["ZOHO_REFRESH_TOKEN"],
      data_center: :eu,    # :us (default), :eu, :in, :au, :jp, :ca, :cn, :sa
      api_version: "v8"    # default
    ),
    options: {
      rate_limit: { max_requests: 10, period: 1.second },
    }
  )
end
```

`data_center` must be the one hosting your Zoho organisation: it selects both the API server (`www.zohoapis.<dc>`) and the Accounts server issuing tokens (`accounts.zoho.<dc>`).

**Access token sharing.** A refresh token only keeps a limited number of access tokens alive at once: Zoho revokes the oldest beyond that. If every worker process refreshed on its own, they would revoke each other's tokens. The token is therefore stored in `Etlify.config.cache_store` (read when the adapter is built) and reused by every process sharing that store. Use a store shared across processes (Redis, Memcached) in production. Pass `token_cache:` to pick another store, or `token_cache: false` to keep the token per process. When Zoho rejects a token (`INVALID_TOKEN`), the adapter refreshes it and retries the call once.

### Behaviour

- `match_by`: records without a `crm_id` go through Zoho's native `POST /{module}/upsert` with the matching property as the only `duplicate_check_fields`. Zoho finds the existing record **server side**. The adapter deliberately avoids the search API, whose index lags behind writes: a record created a moment earlier would not be found and would be created twice.
- The matching property must therefore be a field Zoho accepts as a duplicate check field: a system unique field (`Email` on Contacts and Leads, `Account_Name` on Accounts, …) or a custom field marked **"Do not allow duplicate values"**. Otherwise Zoho rejects the call: `ValidationFailed` when the refusal comes as a record entry inside `data`, or the class matching the HTTP status (usually `ApiError`) when Zoho rejects the request as a whole. In a batch, both send `BatchSyncJob` to its sequential fallback.
- The payload is synced as-is. Because the upsert endpoint reads the duplicate check value from the record, the matching value is injected into the record when the payload does not carry it (as with Airtable). On a matched record, Zoho rewrites the field with the value it was matched on.
- `crm_id`: if known, the adapter skips matching and `PUT`s on `/{module}/{crm_id}`.
- Batch operations use the native endpoints, 100 records per call (auto-sliced): `batch_upsert!` (`POST /{module}/upsert`), `batch_update!` (`PUT /{module}`), `batch_delete!` (`DELETE /{module}?ids=…`).
- Zoho workflows, approvals and blueprints fire as they would for any API write.

### Example: contact upsert by email

```ruby
class User < ApplicationRecord
  include Etlify::Model

  zoho_etlified_with(
    serializer: UserZohoSerializer, # {Last_Name:, First_Name:, Email:, ...}
    crm_object_type: "Contacts",
    match_by: {property: :Email, value: ->(user) { user.email }}
  )
end

# Later
user.zoho_sync!
```

### Errors

Zoho reports failures **per record**, inside `data`, sometimes behind a 2xx status. Any failed record raises `Etlify::ValidationFailed` with the Zoho `code` and `details` (for instance `{"api_name": "Last_Name"}` or `{"json_path": "$.data[3].Email"}`). In a batch, this sends `BatchSyncJob` to its sequential fallback, which isolates the offending record. Replaying the batch record by record is safe because matching happens server side. Request-wide failures map to the standard hierarchy:

| HTTP status | Raised class               |
| ----------- | -------------------------- |
| 401, 403    | `Etlify::Unauthorized`     |
| 404         | `Etlify::NotFound`         |
| 409, 422    | `Etlify::ValidationFailed` |
| 429         | `Etlify::RateLimited`      |
| other 4xx/5xx | `Etlify::ApiError`       |
| transport   | `Etlify::TransportError`   |

A failed token refresh raises `Etlify::Unauthorized` (or `RateLimited` / `ApiError` on 429 / 5xx). Exceeding Zoho's quota of 10 refreshes per 10 minutes per refresh token (`{"error": "Access Denied"}` behind a 200) raises `RateLimited`, whose `retry_after` (60 seconds) delays the `BatchSyncJob` re-enqueue (`SyncJob` ignores it and retries after a fixed minute, up to 3 attempts). `delete!` returns `false` when the record does not exist (`INVALID_DATA` or 404), and `batch_delete!` treats such ids as already deleted.

---

## Writing your own adapter

Implement the following interface:

```ruby
module Etlify
  module Adapters
    class MyCrmAdapter
      # Must return the remote CRM ID as a String.
      # Contract:
      # - When crm_id is provided, update directly (no search).
      # - Otherwise, find the record through match_property/match_value.
      # - Sync the payload as-is: never write match_property on an existing
      #   record unless the payload includes it; only set it at creation
      #   when the payload does not carry it.
      def upsert!(object_type:, payload:, match_property:, match_value:, crm_id: nil)
        # Call your CRM API to create or update
        # Return the CRM id (e.g. "12345")
      end

      # Must return true/false
      def delete!(object_type:, crm_id:)
        # Call your CRM API to delete the record
        # Return true when the remote says it has been removed
      end

      # Optional, enables the batch path of BatchSyncJob for first-time
      # syncs. inputs is an Array of {value:, properties:} hashes; must
      # return a Hash mapping each input's value (as provided) to the CRM id.
      # def batch_upsert!(object_type:, inputs:, match_property:)
      # end

      # Optional, enables the batch path for records that already have a
      # crm_id. records is an Array of {crm_id:, properties:} hashes; must
      # return an identity Hash {crm_id => crm_id}.
      # def batch_update!(object_type:, records:)
      # end
    end
  end
end
```

> Keep your adapter stateless and pure. Pass all needed options explicitly and let your initializer construct it with credentials.

---

## Best practices · FAQ · Troubleshooting

### General tips

- **Start small**: sync only the fields you truly need in your serializer. You can add more later.
- **Stable payloads**: avoid non-deterministic fields (timestamps, random IDs) in the payload; they defeat idempotence.
- **Guard with `sync_if`**: skip incomplete records (e.g. no email) to reduce noise.
- **Queue selection**: route `SyncJob` to a dedicated low-priority queue to keep UX jobs snappy.

### Common questions

- **Nothing seems to happen when I call `crm_sync!`**
  Ensure you ran the migration generator and migrated the database. Also verify your `sync_if` predicate returns `true` and the serializer returns a Hash.

- **My payload keeps re-syncing even when nothing changed**
  Confirm your serializer output is stable and keys are consistently ordered/typed. If you add transient data, the digest will change on every run.

- **How do I force a refresh?**
  Change the payload (or clear the stored digest for that record) and run `crm_sync!` again. You can also add a temporary flag inside your serializer if needed.

- **Where is the CRM ID stored?**
  Etlify maintains sync state (last digest and remote ID) in your app’s database so it can skip or delete correctly.

- **Can I batch synchronise?**
  Use `Etlify::BatchSync::StaleRecordsSyncer.call(...)`. Keep batches small and let your queue handle back-pressure.

### Debugging checklist

- Credentials present and valid (e.g. `HUBSPOT_PRIVATE_APP_TOKEN`).
- Adapter set (default is a no-op NullAdapter).
- Jobs worker running (when using async).
- Serializer returns a Hash with the expected field names.
- Database table for sync state exists and is reachable.

---

## Testing

Run the test suite:

```bash
bundle exec rspec
```

### Stubbing the adapter in specs

```ruby
# In your spec
fake_adapter = instance_double("Adapter")
allow(fake_adapter).to receive(:upsert!).and_return("crm_123")
allow(fake_adapter).to receive(:delete!).and_return(true)

# Override the registry for this CRM (ex: :hubspot)
Etlify::CRM.register(
  :hubspot,
  adapter: fake_adapter,
  options: {}
)

user = create(:user, email: "someone@example.com")

# Enqueue or perform a sync for this CRM
user.hubspot_sync!(async: false)

expect(fake_adapter).to have_received(:upsert!).with(
  object_type: "contacts",
  payload: hash_including(email: "someone@example.com"),
  match_property: anything,
  match_value: anything,
  crm_id: nil
)

```

---

## Adapters included

- `Etlify::Adapters::NullAdapter` (default; no-op). It enforces the same
  contract as the real adapters: a blank `match_value` without a known
  `crm_id` raises `ArgumentError`, so dev/test surfaces the same `:error`
  results as production instead of fake-syncing with a generated id.
- `Etlify::Adapters::HubspotV3Adapter` (API v3, with native batch support)
- `Etlify::Adapters::AirtableV0Adapter` (API v0, with native batch support)
- `Etlify::Adapters::IntercomAdapter` (REST API, sequential batch via single-record loop)
- `Etlify::Adapters::ZohoCrmAdapter` (API v8, OAuth refresh token, with native batch support)

---

## Licence

**MIT** — see `LICENSE`.

---

## Maintainers & Support

This library is maintained internally. Please open an issue if you need enhancements or have questions.
