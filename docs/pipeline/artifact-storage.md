# Artifact Storage (Phase 3)

Actual artifact byte storage as a separate layer, with a local filesystem backend and an ArtifactManager coordinating storage with metadata persistence.

## Architecture

```
application layer
    |
    v
ArtifactManager           manager.py        coordinates ArtifactStore + PipelineRepository
    |          \
    |           \
    v            v
ArtifactStore  PipelineRepository   store.py + filesystem.py    repository.py
    |                (interface)
    v
LocalFileSystemArtifactStore
```

- **ArtifactStore** (abstract): interface for storing/retrieving/deleting/checking bytes
- **LocalFileSystemArtifactStore**: filesystem implementation with atomic writes, path safety, checksums
- **ArtifactManager**: coordinates byte storage with SQLite metadata persistence
- **PipelineRepository**: existing Phase 2 interface for metadata (unchanged)

## Components

### ArtifactStore (`gitcontext.pipeline.artifacts.store.ArtifactStore`)

Abstract base class defining the storage interface:

| Method | Purpose |
|--------|---------|
| `write(artifact_id, data, metadata)` | Store bytes, return opaque `storage_ref` |
| `read(storage_ref)` | Retrieve all bytes |
| `open(storage_ref)` | Stream bytes via context manager |
| `exists(storage_ref)` | Check existence |
| `delete(storage_ref)` | Delete bytes (for compensation) |
| `get_storage_info(storage_ref)` | Get size, checksum, metadata without reading bytes |

### LocalFileSystemArtifactStore (`gitcontext.pipeline.artifacts.filesystem.LocalFileSystemArtifactStore`)

Filesystem implementation with safety guarantees:

- **Configurable root**: `LocalFileSystemArtifactStore(root_path)`
- **Deterministic storage_ref**: `prefix/suffix.bin` based on artifact_id (first 4 chars as directory)
- **Atomic writes**: write to temp file in same directory, `os.fsync`, then `os.replace`
- **Path traversal prevention**: resolved path must stay within root
- **Symlink detection**: rejects paths containing symlinks
- **Checksums**: SHA-256 computed on write, stored in `.meta` sidecar
- **Temp file cleanup**: on any failure (including `KeyboardInterrupt`, `SystemExit`)
- **Metadata sidecar**: JSON file with `checksum_sha256`, `size_bytes`, custom metadata

### ArtifactManager (`gitcontext.pipeline.artifacts.manager.ArtifactManager`)

Coordinates ArtifactStore with PipelineRepository:

```python
manager = ArtifactManager(repository, store)

# Save artifact (bytes + metadata)
metadata = manager.save_artifact(
    artifact_id="art-1",
    execution_id="exec-1",
    artifact_type="test_report",
    producing_stage="stage1",
    attempt_id="attempt-1",
    data=b"content",
    metadata={"content-type": "application/json"},
)

# Retrieve with integrity verification
metadata, data = manager.get_artifact("art-1")
# Verifies size and SHA-256 checksum automatically

# Metadata only
metadata = manager.get_artifact_metadata("art-1")

# List with filters
artifacts = manager.list_artifacts("exec-1", producing_stage="stage1", artifact_type="test_report")

# Existence checks
manager.artifact_exists("art-1")        # metadata exists
manager.artifact_bytes_exist("art-1")   # bytes exist in store
```

## Integrity Verification

On `get_artifact()` (and `open_artifact()`):

1. Retrieve metadata from repository
2. Read bytes from store using `storage_ref`
3. Verify `size_bytes` matches actual length
4. Verify `checksum_sha256` matches computed SHA-256
4. Raise `ArtifactIntegrityError` on mismatch with expected/actual values

Verification can be disabled per-call:
```python
manager.get_artifact("art-1", verify_checksum=False, verify_size=False)
```

## Persistence Reconciliation (Critical)

If metadata persistence fails after bytes are stored:

1. **Query repository** by `artifact_id`
2. **If exact record exists** (same `storage_ref`): bytes preserved, raise `ArtifactPersistenceOutcomeUnknownError` with `lookup_result="found"`
3. **If record confirmed absent**: bytes deleted, original exception re-raised
4. **If lookup fails/conflicts**: bytes preserved, raise `ArtifactPersistenceOutcomeUnknownError` with `lookup_result="error"` or `"conflict"`

**Never deletes bytes when metadata may have committed.**

### Exception Safety

- `KeyboardInterrupt` and `SystemExit` preserved as primary exceptions
- Cleanup failures wrapped in `ArtifactCleanupError` with original as `__cause__`
- Secondary `BaseException` during reconciliation handled safely
- No broad `BaseException` swallowing

## Error Hierarchy

```
ArtifactError (PipelineError)
├── ArtifactIntegrityError          # checksum/size mismatch
├── ArtifactNotFoundError           # bytes or metadata missing
├── ArtifactAlreadyExistsError      # duplicate artifact_id
├── ArtifactStorageError            # underlying storage failure
├── ArtifactPersistenceOutcomeUnknownError  # ambiguous metadata persistence
└── ArtifactCleanupError            # compensation cleanup failure
```

All derive from `gitcontext.pipeline.core.errors.PipelineError`.

## Usage Example

```python
from gitcontext.pipeline.persistence import SqlitePipelineRepository
from gitcontext.pipeline.artifacts import LocalFileSystemArtifactStore, ArtifactManager

with SqlitePipelineRepository.open("gitcontext.db") as repo:
    store = LocalFileSystemArtifactStore("data/artifacts")
    manager = ArtifactManager(repo, store)

    # Save
    metadata = manager.save_artifact(
        artifact_id="report-1",
        execution_id="exec-123",
        artifact_type="test_report",
        producing_stage="run_tests",
        attempt_id="attempt-456",
        data=b"<testsuite>...</testsuite>",
        metadata={"format": "junit"},
    )

    # Retrieve with verification
    metadata, data = manager.get_artifact("report-1")
    # Raises ArtifactIntegrityError if corrupted

    # Stream large artifact
    metadata, stream = manager.open_artifact("report-1")
    with stream as f:
        for chunk in iter(lambda: f.read(8192), b""):
            process(chunk)
```

## Limitations

- **No cloud storage backends** (S3, GCS, Azure Blob) — only local filesystem
- **No encryption** — bytes stored as-is
- **No garbage collection** — no automatic cleanup of orphaned bytes
- **No streaming writes** — `write()` requires full bytes in memory
- **No deduplication** — identical content stored multiple times
- **No compression** — stored raw
- **Windows symlinks** require admin privileges (tests skipped on Windows)
- **File permissions** not enforced beyond OS defaults

## Testing

Run artifact tests:
```bash
pytest tests/pipeline/test_artifact_store.py tests/pipeline/test_artifact_filesystem.py tests/pipeline/test_artifact_manager.py -v
```

Run full suite:
```bash
pytest -v -W error
pytest -X dev -m pytest -v -W error
```

Coverage includes:
- Binary and empty artifacts
- Duplicate artifact IDs
- Missing artifacts/metadata
- Corrupted bytes (checksum/size mismatch)
- Invalid references
- Path traversal attempts
- Symlink attacks (where supported)
- Partial writes
- Filesystem permission failures
- Temp file cleanup
- Metadata persistence failure scenarios
- `KeyboardInterrupt` / `SystemExit` preservation
- Secondary `BaseException` during reconciliation/cleanup
- Original exception identity preservation