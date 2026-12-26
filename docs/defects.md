# Defect register
| ID | Severity | Status | Note |
|---|---|---|---|
| SB-D01 | medium | OPEN | maxInFlightBatches semaphore allocated but not yet enforced around dispatch; bound exists in Policy, enforcement + test required before RG-06. |
| SB-D02 | medium | OPEN | Deadline expiry checked at dispatch only; a waiter queued past deadline in a long maxWait window completes at flush, not at deadline. Bounded by maxWait<=5s validation. |
| SB-D03 | low | OPEN | Adaptive bypass uses queueDepth=0 approximation at admission. |
No known wrong-result/isolation defect in SB-01 tests. Release NO-GO.
