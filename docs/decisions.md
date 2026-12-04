# Architecture decisions

| Decision | Reason | Trade-off and validation |
|---|---|---|
| Use PostgreSQL logical CDC | Commit operational data before publishing changes | Lag is possible. The capture test compares the stored UUID with the Kafka event. |
| Keep business identity and observation identity separate | A broker replay can create a new offset for the same payment | Bronze stores all offsets. Silver and ClickHouse serving reconcile by payment UUID. |
| Recompute touched Gold windows | Full replay must preserve amounts and counts | Rereading canonical rows costs more than additive updates. It also lets late payments correct older windows. |
| Separate watermarked health windows | Operational event-time state should be bounded | These windows count transport observations. They are separate from the exact financial view. |
| Use file and S3 catalog profiles | Local iteration is fast while object storage requirements remain testable | Switching profiles requires different warehouse and checkpoint paths. |
| Use ClickHouse FINAL for aggregate visibility | Replace duplicate physical rows at query time | FINAL has a query cost. The benchmark measures actual serving queries. |
| Keep PaySim features outside live inference | Live generated INR events lack a validated equivalent feature contract | The dashboard shows historical evidence. Live scoring uses explainable rule versions. |
| Use pull-based Prometheus metrics | Operational samples stay tied to real source and process activity | The Spark textfile reports the latest completed samples. Scrape timing can omit very short batches. |
