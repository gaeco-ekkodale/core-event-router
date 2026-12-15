# Memory

The router holds of the graph only what a step is working on:

- **A block of a batch** (`Router:BlockSize`, 5000 events) loads its nodes (for a relation the
  subject), its relations and the open conflicts of these nodes before checking; what the database
  lacks is remembered as absent.
- **A snapshot** first loads what its source delivered through its use case before, by provenance:
  the nodes with their open conflicts, the relations with their subjects and the classifications of
  their objects.
- **Single changes** of a read load their nodes and relations, a conflict resolution the conflict with
  node (and relation); the outbox loads what it is to send. Of the other end of a relation only the
  classification is loaded.
- **Rights** are read per step only for the classifications held, and forgotten after it.
- **Distribution after rights changes and deletion of a use case** work page by page (5000 nodes).
- Once the step is saved, the router **forgets** everything except the conflict counter.
- A batch's states are built while sending, 5000 at a time, and saving builds a statement of 5000 rows
  while the previous one runs. A batch copies at most 10,000 nodes and relations for the rollback.
- After a batch with at least 10,000 events or changed elements, a blocking garbage collection gives
  memory back to the system.
- Nodes are compact in memory: properties, existence and contributions in arrays instead of
  dictionaries (`SmallMap`), sources, actors and names pooled, equal setters shared.

The image (`Server/Api/Dockerfile`) sets for the runtime:

| Variable | Value | Why |
|---|---|---|
| `DOTNET_gcServer` | `0` | workstation GC: one heap instead of one per core |
| `DOTNET_GCConserveMemory` | `7` | compacts sooner instead of growing the heap |
| `DOTNET_GCHeapHardLimit` | `0x60000000` (1.5 GiB) | safety net against a runaway heap |
| `MALLOC_ARENA_MAX` | `2` | glibc otherwise keeps up to eight arenas per core for native allocations (librdkafka) |

The compose file can override each. librdkafka buffers outside the managed heap: the producer holds
at most 64 MB or 100,000 messages waiting for the broker, the inbox consumer reads at most 32 MB
ahead. The projections each hold one batch (up to 2000 messages or 16 MB) and a fetch buffer of 16 MB.

Measured with `MemoryTests` (57,000 nodes with ten values each, half with a second source, 170,000
relations; process working set on Windows, settings above):

| | Working set |
|---|---|
| after start | 105 MB |
| peak, batch of 227,000 events over the existing graph | 594 MB |
| peak, batch that creates the graph (227,001 states) | 745 MB |
| after the batch | 117 MB |

More reading use cases cost messages, hardly memory: states are built 5000 at a time while sending.
