# Durable File

A small Python library for replacing local files, saving related files in order,
creating new outputs without overwriting existing names, and computing SHA-256
checksums. Requires Python 3.11 or later and has no runtime dependencies.

## Install

```bash
python -m pip install git+https://github.com/AlexRedby/durable-file.git@v0.1.2
```

The original release remains available under the tag `durable-file-v0.1.0`.

## Replace a file

```python
from pathlib import Path
from durable_file import atomic_output_path, atomic_write_json, sha256_file

folder = Path("data")
index = atomic_write_json(folder / "index.json", {"ready": True}, directory_mode=0o700)
with atomic_output_path(folder / "report.txt") as temporary:
    temporary.write_text(f"Index SHA-256: {sha256_file(index)}\n", encoding="utf-8")
```

`atomic_write_bytes`, `atomic_write_text` and `atomic_write_json` write a temporary
file in the destination directory, flush and sync its contents, then replace the
destination. Readers see the previous file or the complete replacement on file
systems that support atomic rename. JSON uses UTF-8 and ends with a newline.

Use `atomic_output_path` for a producer that takes a filename. It preserves the
extension. Close the output before leaving the block. The producer controls
whether to sync its contents. An exception in the block cancels publication.

## Save related files

```python
from pathlib import Path
from durable_file import replace_file_group

replace_file_group(
    {
        Path("project/document.txt"): b"Hello",
        Path("project/metadata.json"): b'{"revision": 1}\n',
    }
)
```

The group is staged before any replacement. Files are published in mapping order.
A directory at a destination raises `IsADirectoryError` and stays in place.
On failure, the library attempts rollback in reverse order, including removal of
new files. If a restore fails, the backup remains on disk. The original exception
includes notes with the failed paths and recovery errors. A failure during backup
cleanup after a successful publication can leave backups alongside the new files.

## Create only new files

```python
from durable_file import create_new_output_group

with create_new_output_group("export/a.txt", "export/b.txt") as (first, second):
    first.write_text("A", encoding="utf-8")
    second.write_text("B", encoding="utf-8")
```

Each output is published with an exclusive hard link. A name created during the
block causes `FileExistsError` and keeps the existing entry. A file system without
hard links raises an error. The library never falls back to overwriting a file.
Close and, if needed, sync producer outputs before leaving the block.

## Stage without publishing

```python
from durable_file import staged_json

with staged_json("data/preview.json", {"status": "draft"}) as preview:
    print(preview.read_text(encoding="utf-8"))
```

`staged_bytes` and `staged_json` yield a synced temporary file next to the target.
The caller can move it into place. Any temporary file left at that path is
removed on exit.

## Limits

- Use distinct paths to ordinary files in trusted directories. Coordinate writers
  for replacements and readers that require a consistent group. Groups change one
  path at a time. A path may briefly be absent during backup and replacement.
- Create-only publication protects each name at creation time. Rollback skips a
  detected replacement, but checking identity and unlinking are separate operations.
  Coordinate concurrent changes to already published files.
- Rollback handles exceptions in the running process. A process crash can leave
  a partial group. Directory entries are not synced, so a successful return alone
  does not guarantee persistence through a power loss.
- `directory_mode` applies to every new parent directory subject to the process
  umask and platform support. Existing directories keep their permissions.

## Development

```bash
python -m pip install -e . mypy ruff
python -m unittest discover -s tests
python -m mypy --strict src
ruff check .
ruff format --check .
```
