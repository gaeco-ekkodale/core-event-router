# The map

The router is in the middle. On the left the modules with their inboxes
(`ekkodale.gaeco.graph.inbox.{module}`), on the right the state topics per use case and, far right,
the modules that read them. With more than six use cases the state topics are folded into one node;
"aufklappen" shows them one by one. The state topic of a deleted use case stays on the broker and is
hidden; "Gelöschte zeigen" shows it dashed and marked as deleted (the browser remembers the choice).

Above is a band for the package topics (`ekkodale.gaeco.{app}.public.…`) and all other topics: on the
left the module that writes, in the middle the topic, on the right the modules that read it. What the
router reads itself (guidelines, access, use cases, ontologies) runs as a line from the top into the
router; while the router waits for these rules the line is thick and yellow.

- Each node shows its name and at most two numbers: a topic its messages and write rate, an inbox its
  rate, its lag in the router or when something last came, a reading module its lag.
- The colour at the left edge says how data flows: current, catching up, not catching up or stalled,
  error, no rights, or not measurable; the legend is above the map. Moving lines: something flows
  right now. A group that commits no offsets cannot be measured; its line is dotted.
- Hover a node or line to highlight what belongs to it. Click for details on the side: topic name,
  partitions, cleanup, every reading group with position, rate, lag and estimate ("~2 min", or
  "holt nicht auf" when it does not catch up), members and errors; for an inbox the router's
  decisions with a link into **Entscheidungen**. Esc or a click on an empty spot closes them.
- The filter field shows only one module, use case or topic and what hangs on it.

The map refreshes every 5 s while it is open.
