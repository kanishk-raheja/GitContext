"""Pipeline Core: durable, resumable, observable pipeline execution.

Sub-packages:
    core           definitions, errors (later: stage interface, registry, orchestrator)
    state          state enums, transition table, StateManager
    execution      execution and stage-execution records
    artifacts      artifact metadata (later: store and manager)
    persistence    (Step 2) repository interface and SQLite implementation
    observability  (Step 8) structured execution events and history
    definitions    (Step 9) placeholder inbound / outbound / synchronization pipelines
"""
