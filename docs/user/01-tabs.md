# Tabs

| Tab | What you see and do |
|---|---|
| **Karte** (map) | Every Kafka topic under `ekkodale.gaeco.` around the router, read from left to right (see [The map](02-the-map.md)). |
| **Übersicht** (overview) | Phase of the router, the projections it waits for, inboxes, counts, and the most recently deleted use cases with what the router removed. |
| **Batches** | Batches with progress, mode, rejection reasons, and single changes. |
| **Konflikte** (conflicts) | Base, current and wanted state side by side. Resolve with "Aktuellen behalten" (keep current), "Anderen übernehmen" (take the other) or, for values, a value of your own. The decision is a change of the router on the node's current version, sent to every use case that may read it. |
| **Entscheidungen** (decisions) | The last 2000 decisions: per batch, single change, skipped message or deleted use case; filter by module, outcome or text. |
| **Knoten** (nodes) | Search a node by id or value; version, archive status, existence and where every value comes from. |
| **Senden** (send) | Send one inbox event as the module `debug` into a use case and see the decision. |

A conflict names the sender's use case. What the rules are is in [Architecture](../developer/01-architecture.md).
