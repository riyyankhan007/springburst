# ADR-001: JDK-only core before Spring adapter
Decision: implement typed programmatic core first; annotations are a thin later adapter. Rationale: SB-020/SB-032, testable isolation/state machine without proxy magic. Consequence: no @BurstRead yet; programmatic API is the contract.
