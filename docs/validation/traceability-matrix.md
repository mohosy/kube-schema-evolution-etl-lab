# Traceability Matrix

| Requirement | Implementation | Evidence |
|---|---|---|
| Versioned contract validation | `src/quality/validator.py` | `tests/unit/test_validator.py` |
| Compatibility gate | `src/quality/gate.py` + `src/etl/pipeline.py::stage_gate_compatibility` | `tests/unit/test_gate.py` |
| Canonical summary transform | `src/etl/transform.py` | `tests/unit/test_transform.py` |
| Replay-safe serving writes | `src/etl/publish.py` | `tests/integration/test_postgres_upsert.py` |
