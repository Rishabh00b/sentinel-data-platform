# Sentinel data dictionary

| Dataset | Grain and key | Important fields |
|---|---|---|
| Operational payments | One immutable row per payment UUID | Account, method, integer paise, UTC event time, optional merchant/device, rule assessment |
| Reviews | One decision per review UUID | Payment UUID foreign key, investigating/dismissed/confirmed decision, note, UTC recorded time |
| Customer / account | Stable fictional IDs | Two numbered accounts can map to one generated customer |
| Merchant / device | Fictional merchant ID and account-scoped device ID | Merchant category, device owner account |
| Kafka capture | Three partitions, ordering per partition | Debezium c/r operation, transaction row, Kafka timestamp and offset |
| Iceberg capture | One physical observation per topic, partition, offset | Raw JSON, broker time, typed payment data and validation reason |
| Iceberg silver_payments | One canonical payment UUID | Earliest valid accepted observation, amount, score and event-time bucket |
| Iceberg gold_payment_windows | One UTC five-minute bucket and method | Exact count, integer paise total, rule-alert count |
| Iceberg event_health | One finalized event-time bucket and method | Count of accepted broker envelopes within watermark policy |
| ClickHouse payments | Physical writes can repeat, UUID defines logical row | Amount, event time, method and score. Aggregates query FINAL. |
| PaySim archive | One synthetic historical transaction per row | Step, method, amount, origin/destination IDs and balances, isFraud target, isFlaggedFraud source rule flag |

Currency for live simulation is INR, stored in paise. PaySim amounts retain their original unit. Opening balances are available to the historical experiment. Ending balances and source fraud flags are excluded from model inputs. The archive remains external to Git.
