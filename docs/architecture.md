# Architecture

## Components

- HTTP server: standard-library `net/http` router in `cmd/server`.
- Auth middleware: HS256 JWT validation and RBAC in `internal/auth`.
- REST adapter: contract endpoints in `internal/adapter/rest`.
- GraphQL adapter: legacy publication and license operations in `internal/adapter/graphql`.
- Use cases: publication upload/encryption and license issuing in `internal/usecase/lcp`.
- Repositories: in-memory by default, JSON-backed metadata when `DATA_DIR` is configured.
- Storage: filesystem-backed encrypted content under `LCP_STORAGE_FS_DIR`, or S3-compatible storage when `LCP_STORAGE_MODE=s3`.
- Webhooks: optional HTTP event delivery for publication and license lifecycle events.
- Audit log: local or JSON-backed action history for publication and license changes.
- Tenancy: publications and licenses carry a tenant ID and reads are filtered by the authenticated tenant.

## Data Flow

```text
Client
  -> JWT/RBAC middleware
  -> REST or GraphQL handler
  -> LCP use case
  -> encrypter/license service
  -> metadata repository
  -> publication storage
```

When S3 storage is enabled, publication download routes return a short-lived signed URL instead of streaming the object through the API process.

## License Lifecycle Semantics

License state is derived from two inputs: the stored `status` and the loan
`endDate`. The effective status is resolved at read time:

| Stored status | `endDate` in the past | Effective status | Usable |
| --- | --- | --- | --- |
| `ready` | no | `ready` | yes |
| `ready` | yes | `expired` | no |
| `revoked` | either | `revoked` | no |

Guarantees enforced by `internal/usecase/lcp/license` and the repositories:

- **Revocation is terminal.** `PATCH /api/v1/admin/licenses/{id}` only writes
  `endDate`, never `status`, so a revoked license cannot be made usable again by
  moving its end date into the future.
- **Revocation wins over a concurrent reschedule.** Both operations mutate the
  stored row through `LicenseRepository.UpdateAtomic`, which holds a write lock
  (in-memory) or `SELECT ... FOR UPDATE` (PostgreSQL) for the duration of the
  change.
- **Duplicate and concurrent revocations converge.** In-process calls are
  coalesced, and across processes a short-lived `revoking` claim ensures only one
  caller writes the terminal state to the external status service and the audit
  log.
- **A failed revocation leaves no split state.** The external status call has a
  2s budget; on failure the claim is rolled back to `ready`, no audit entry is
  written, and the API returns `503`.
- **Readers cannot keep using a revoked/expired license.** The status document
  reports `expired`/`cancelled` and omits the `license` link, and the `.lcpl`
  download endpoint returns `403` for any non-usable license.
- **Terminal states survive restart.** The JSON repositories persist atomically
  (temp file + rename) and PostgreSQL migrations add `status_updated_at`.

## Production Notes

The local JSON repository is suitable for a single-writer deployment and acceptance testing. For production metadata persistence, use PostgreSQL and run the included migrations in `migrations/`.
