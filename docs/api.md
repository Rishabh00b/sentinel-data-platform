# Sentinel API

The FastAPI documentation is available at http://localhost:8000/docs after startup. HTTP examples use PowerShell's `curl.exe` or WSL's `curl`. For authenticated routes pass the configured key in `X-API-Key`. Sample requests can use the loopback profile with both keys unset.

| Method and route | Inputs | Result |
|---|---|---|
| POST /transactions | UUID, synthetic account, payment method, integer amount_paise, timezone-aware occurred_at, optional merchant/device | Stored payment and original versioned assessment. Same UUID with changed payload returns 409. |
| GET /transactions/{event_id} | Payment UUID | Stored payment and assessment or 404 |
| GET /transactions | account, limit, after | Account payment history in UUID cursor order |
| POST /transactions/{event_id}/reviews | Review UUID, decision, nonempty note | Append-only review or duplicate acknowledgment |
| GET /transactions/{event_id}/reviews | Payment UUID and optional limit | Reviews ordered most recent first |
| GET /analytics/overview | None | Payments, paise and alerts grouped by method |
| GET /analytics/entities | group=merchant or group=customer, optional limit | Ranked tracked entities |
| GET /health | None | Database health |
| GET /metrics | None | Prometheus text including configured sampled metrics |

Example request payload. Submit it twice to observe the same stored assessment.

```json
{
  "id": "a7edead1-3f1d-4e18-b63b-da40299ea4d1",
  "account": "A42",
  "method": "UPI",
  "amount_paise": 12500000,
  "occurred_at": "2026-01-01T00:00:00Z",
  "merchant": "M12",
  "device": "A42-D1"
}
```

The domain expects fictional identifiers. A device must belong to the submitted account. The ClickHouse profile can lag behind accepted writes and returns 503 if the serving store cannot answer. Query transaction details to confirm immediate persistence.
