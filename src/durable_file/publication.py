"""Publish individual files and ordered groups of local files."""

from __future__ import annotations

import errno
import json
import os
import stat
import tempfile
from collections.abc import Iterator, Mapping
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import TypeVar

PathInput = str | os.PathLike[str]
ByteContent = bytes | bytearray | memoryview
_PathT = TypeVar("_PathT", bound=PathInput)


def _mkdir(directory: Path, mode: int) -> None:
    # Path.mkdir(parents=True) applies mode only to the last component.
    try:
        directory.mkdir(mode=mode, exist_ok=True)
    except FileNotFoundError:
        if directory == directory.parent:
            raise
        _mkdir(directory.parent, mode)
        directory.mkdir(mode=mode, exist_ok=True)


@dataclass
class _StagedFile:
    path: Path
    moved: bool = False

    def replace(self, destination: Path) -> None:
        os.replace(self.path, destination)
        # Another writer can now reuse the old name.
        self.moved = True


@contextmanager
def _temporary(
    destination: Path, directory_mode: int | None, *, suffix: str | None = None
) -> Iterator[tuple[int, _StagedFile]]:
    if directory_mode is None:
        destination.parent.mkdir(parents=True, exist_ok=True)
    else:
        _mkdir(destination.parent, directory_mode)
    descriptor, name = tempfile.mkstemp(
        dir=destination.parent,
        prefix=f".{destination.stem}.",
        suffix=suffix if suffix is not None else f".tmp{destination.suffix}",
    )
    temporary = _StagedFile(Path(name))
    try:
        yield descriptor, temporary
    except BaseException as error:
        if not temporary.moved:
            _discard(temporary.path, error)
        raise
    else:
        if not temporary.moved:
            temporary.path.unlink(missing_ok=True)


def _discard(path: Path, error: BaseException) -> None:
    try:
        path.unlink(missing_ok=True)
    except OSError as failure:
        error.add_note(f"Could not remove {path}: {failure}")


@contextmanager
def _output_path(destination: Path, directory_mode: int | None) -> Iterator[_StagedFile]:
    with _temporary(destination, directory_mode) as (descriptor, temporary):
        os.close(descriptor)
        yield temporary


@contextmanager
def atomic_output_path(path: PathInput, *, directory_mode: int | None = None) -> Iterator[Path]:
    """Yield a sibling path and replace the destination when the producer succeeds."""
    destination = Path(path)
    with _output_path(destination, directory_mode) as temporary:
        yield temporary.path
        temporary.replace(destination)


def _write(descriptor: int, content: ByteContent) -> None:
    with os.fdopen(descriptor, "wb") as output:
        output.write(content)
        output.flush()
        os.fsync(output.fileno())


@contextmanager
def staged_bytes(
    path: PathInput,
    content: ByteContent,
    *,
    directory_mode: int | None = None,
) -> Iterator[Path]:
    """Yield a synced sibling file without publishing it."""
    with _temporary(Path(path), directory_mode) as (descriptor, temporary):
        _write(descriptor, content)
        yield temporary.path


def _json_bytes(
    value: object, ensure_ascii: bool, indent: int | str | None, sort_keys: bool
) -> bytes:
    rendered = json.dumps(value, ensure_ascii=ensure_ascii, indent=indent, sort_keys=sort_keys)
    return (rendered + "\n").encode("utf-8")


@contextmanager
def staged_json(
    path: PathInput,
    value: object,
    *,
    ensure_ascii: bool = False,
    indent: int | str | None = 2,
    sort_keys: bool = False,
    directory_mode: int | None = None,
) -> Iterator[Path]:
    """Stage newline-terminated UTF-8 JSON with the same options as atomic_write_json."""
    content = _json_bytes(value, ensure_ascii, indent, sort_keys)
    with staged_bytes(path, content, directory_mode=directory_mode) as temp:
        yield temp


def atomic_write_bytes(
    path: PathInput,
    content: ByteContent,
    *,
    directory_mode: int | None = None,
) -> Path:
    destination = Path(path)
    with _temporary(destination, directory_mode) as (descriptor, temporary):
        _write(descriptor, content)
        temporary.replace(destination)
    return destination


def atomic_write_text(
    path: PathInput,
    content: str,
    *,
    encoding: str = "utf-8",
    directory_mode: int | None = None,
) -> Path:
    return atomic_write_bytes(path, content.encode(encoding), directory_mode=directory_mode)


def atomic_write_json(
    path: PathInput,
    value: object,
    *,
    ensure_ascii: bool = False,
    indent: int | str | None = 2,
    sort_keys: bool = False,
    directory_mode: int | None = None,
) -> Path:
    content = _json_bytes(value, ensure_ascii, indent, sort_keys)
    return atomic_write_bytes(path, content, directory_mode=directory_mode)


def _backup(destination: Path) -> Path | None:
    try:
        mode = destination.lstat().st_mode
    except FileNotFoundError:
        return None
    if stat.S_ISDIR(mode):
        raise IsADirectoryError(errno.EISDIR, os.strerror(errno.EISDIR), destination)

    descriptor, name = tempfile.mkstemp(
        dir=destination.parent, prefix=f".{destination.name}.backup.", suffix=".tmp"
    )
    backup = Path(name)
    os.close(descriptor)
    try:
        os.replace(destination, backup)
    except BaseException as error:
        _discard(backup, error)
        raise
    return backup


def replace_file_group(
    files: Mapping[_PathT, ByteContent], *, directory_mode: int | None = None
) -> tuple[Path, ...]:
    """Publish in mapping order. On failure restore prior files and retain failed backups."""
    entries = {Path(path): content for path, content in files.items()}
    if not entries:
        raise ValueError("at least one file is required")
    if len(entries) != len(files):
        raise ValueError("file destinations must be unique")

    with ExitStack() as stack:
        staged = {}
        for destination, content in entries.items():
            descriptor, temporary = stack.enter_context(
                _temporary(destination, directory_mode, suffix=".staged")
            )
            _write(descriptor, content)
            staged[destination] = temporary

        previous: dict[Path, Path | None] = {}
        try:
            for destination, temporary in staged.items():
                backup = _backup(destination)
                if backup is not None:
                    previous[destination] = backup
                temporary.replace(destination)
                previous.setdefault(destination, None)
        except BaseException as error:
            for destination, backup in reversed(previous.items()):
                if backup is None:
                    _discard(destination, error)
                    continue
                try:
                    os.replace(backup, destination)
                except OSError as failure:
                    error.add_note(f"Could not restore {destination} from {backup}: {failure}")
            raise
        for backup in previous.values():
            if backup is not None:
                backup.unlink()
    return tuple(entries)


@contextmanager
def create_new_output_group(
    *paths: PathInput, directory_mode: int | None = None
) -> Iterator[tuple[Path, ...]]:
    """Publish staged files using exclusive hard links. Existing names always win."""
    destinations = tuple(Path(path) for path in paths)
    if not destinations or len(set(destinations)) != len(destinations):
        raise ValueError("output destinations must be unique and non-empty")
    if any(os.path.lexists(path) for path in destinations):
        raise FileExistsError("create-new output group requires new destinations")

    with ExitStack() as stack:
        staged = {
            path: stack.enter_context(_output_path(path, directory_mode)).path
            for path in destinations
        }
        yield tuple(staged.values())
        published: list[Path] = []
        try:
            for destination, temporary in staged.items():
                os.link(temporary, destination)
                published.append(destination)
        except BaseException as error:
            for destination in reversed(published):
                try:
                    # A different writer may have replaced our link since publication.
                    if os.path.samestat(destination.lstat(), staged[destination].lstat()):
                        destination.unlink()
                except FileNotFoundError:
                    pass
                except OSError as failure:
                    error.add_note(f"Could not roll back {destination}: {failure}")
            raise
