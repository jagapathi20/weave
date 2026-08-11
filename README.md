## The Less total order is the entire mechanism
Every replica, applying every op, uses the exact same deterministic rule (integrate) to decide where a character goes. There's no negotiation between replicas, no "last write wins" arbitration server — just pure math that happens to agree everywhere it's computed. That's what "conflict-free" actually means: not "conflicts don't happen," but "there's a provably unique right answer regardless of who computes it or in what order."

## Tombstones, not deletion.
LocalDelete never removes an Element from the slice — it just flags Deleted: true. Try to reason through why: if Alice deletes a character and Bob, concurrently, inserts something anchored to that same character's ID (LeftOrigin), Bob's op needs that ID to still exist in the structure when it arrives at Alice's replica, or integrate has nothing to anchor against. This is a real cost (tombstones accumulate forever in this simple version — production CRDTs eventually garbage-collect them once every replica has acknowledged seeing the delete, which is its own protocol).

## A known, deliberate limitation
ApplyRemoteInsert/ApplyRemoteDelete return an error if the referenced ID isn't found yet — this assumes causal delivery (an op never arrives before the op it depends on). Our WebSocket Hub actually does guarantee this for free, since TCP preserves order and the Hub broadcasts synchronously in receipt order. If you ever added multi-hub horizontal scaling (Phase 5 from the original roadmap) without care, this assumption could break, and you'd need either a buffering/retry mechanism or a vector-clock-based causal delivery layer. Good thing to mention if an interviewer asks "what would break at scale."

## O(n) indexOf
every insert/delete does a linear scan. Fine for a resume-project demo; a real implementation would use a balanced tree or skip list keyed by ID for O(log n). Worth flagging as a known scaling limitation you're aware of, not something you missed.