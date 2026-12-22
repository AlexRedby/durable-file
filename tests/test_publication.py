import hashlib
import json
import os
import stat
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from durable_file import (
    atomic_output_path,
    atomic_write_bytes,
    atomic_write_json,
    atomic_write_text,
    create_new_output_group,
    replace_file_group,
    sha256_file,
    staged_bytes,
    staged_json,
)


class PublicationTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.first = self.root / "first"
        self.second = self.root / "second"

    def test_json_writers_match_exact_bytes_and_streaming_hash(self):
        value = {"name": "Beyoncé", "data": [1, 2]}
        for options in ({}, {"ensure_ascii": True, "sort_keys": True, "indent": None}):
            expected = (
                json.dumps(value, **({"ensure_ascii": False, "indent": 2} | options)) + "\n"
            ).encode()
            with staged_json(self.first, value, **options) as staged:
                self.assertEqual(staged.read_bytes(), expected)
                self.assertFalse(self.first.exists())
            self.assertFalse(staged.exists())
            self.assertEqual(atomic_write_json(self.first, value, **options), self.first)
            self.assertEqual(self.first.read_bytes(), expected)
            self.assertEqual(
                sha256_file(self.first, chunk_size=3), hashlib.sha256(expected).hexdigest()
            )
            self.first.unlink()

    def test_hash_rejects_nonpositive_chunks(self):
        for size in (0, -1):
            with self.assertRaises(ValueError):
                sha256_file(self.first, chunk_size=size)

    def test_staged_bytes_and_text(self):
        with staged_bytes(self.first, memoryview(b"ready")) as staged:
            self.assertEqual(staged.read_bytes(), b"ready")
            self.assertFalse(self.first.exists())
        self.assertFalse(staged.exists())
        atomic_write_text(str(self.first), "café", encoding="latin-1")
        self.assertEqual(self.first.read_bytes(), b"caf\xe9")

    def test_reused_temporary_names_survive_publication_and_rollback(self):
        real_replace = os.replace
        reused = []

        def reuse_name(source, destination):
            if destination == self.second:
                raise OSError("second failed")
            real_replace(source, destination)
            Path(source).write_bytes(b"other writer")
            reused.append(Path(source))

        with patch("durable_file.publication.os.replace", reuse_name):
            with atomic_output_path(self.root / "output") as temporary:
                temporary.write_bytes(b"output")
            atomic_write_bytes(self.root / "bytes", b"data")
            atomic_write_json(self.root / "json", {})
            replace_file_group({self.root / "group": b"data"})
            with self.assertRaisesRegex(OSError, "second failed"):
                replace_file_group({self.first: b"one", self.second: b"two"})
        self.assertFalse(self.first.exists())
        self.assertEqual(len(reused), 5)
        for path in reused:
            self.assertEqual(path.read_bytes(), b"other writer")

    def test_interrupted_producer_keeps_original_and_cleans_up(self):
        output = self.root / "image.png"
        output.write_bytes(b"old")
        with self.assertRaisesRegex(RuntimeError, "stop"):
            with atomic_output_path(output) as temp:
                self.assertEqual(temp.suffix, ".png")
                temp.write_bytes(b"partial")
                raise RuntimeError("stop")
        self.assertEqual(output.read_bytes(), b"old")
        self.assertEqual(list(self.root.iterdir()), [output])

    def test_failed_fsync_never_replaces_original(self):
        self.first.write_bytes(b"old")
        with patch("durable_file.publication.os.fsync", side_effect=OSError("flush")):
            with self.assertRaisesRegex(OSError, "flush"):
                atomic_write_bytes(self.first, b"new")
        self.assertEqual(self.first.read_bytes(), b"old")
        self.assertEqual(list(self.root.iterdir()), [self.first])

    @unittest.skipUnless(os.name == "posix", "POSIX directory modes")
    def test_permissions_cover_all_new_parents_and_preserve_existing(self):
        parent = self.root / "existing"
        parent.mkdir()
        parent.chmod(0o750)
        original = os.umask(0o022)
        try:
            atomic_write_bytes(parent / "a" / "b" / "data", b"private", directory_mode=0o700)
        finally:
            os.umask(original)
        self.assertEqual(stat.S_IMODE(parent.stat().st_mode), 0o750)
        for directory in (parent / "a", parent / "a" / "b"):
            self.assertEqual(stat.S_IMODE(directory.stat().st_mode), 0o700)

    def test_groups_require_distinct_nonempty_paths(self):
        for paths in ((), (self.first, str(self.first))):
            with self.assertRaises(ValueError):
                with create_new_output_group(*paths):
                    self.fail("invalid output group")
            with self.assertRaises(ValueError):
                replace_file_group(dict.fromkeys(paths, b"data"))

    def test_replace_group_publishes_in_order_and_cleans_backups(self):
        self.first.write_bytes(b"old")
        files = {self.second: b"first", self.first: b"last"}
        self.assertEqual(replace_file_group(files), tuple(files))
        self.assertEqual({p: p.read_bytes() for p in self.root.iterdir()}, files)

    def test_replace_group_refuses_directories_without_moving_them(self):
        self.second.mkdir()
        child = self.second / "file"
        child.write_bytes(b"untouched")
        with self.assertRaises(IsADirectoryError) as failure:
            replace_file_group({self.first: b"new", self.second: b"invalid"})
        self.assertEqual(Path(failure.exception.filename), self.second)
        self.assertEqual(child.read_bytes(), b"untouched")
        self.assertEqual(list(self.root.iterdir()), [self.second])

    def test_partial_replace_restores_old_files_and_removes_new_ones(self):
        self.first.write_bytes(b"old-first")
        self.second.write_bytes(b"old-second")
        new = self.root / "new"
        real_replace = os.replace

        def fail_second(source, destination):
            if destination == self.second and Path(source).read_bytes() == b"new-second":
                raise OSError("publication")
            real_replace(source, destination)

        with patch("durable_file.publication.os.replace", fail_second):
            with self.assertRaisesRegex(OSError, "publication"):
                replace_file_group(
                    {self.first: b"new-first", new: b"new", self.second: b"new-second"}
                )
        self.assertEqual(self.first.read_bytes(), b"old-first")
        self.assertEqual(self.second.read_bytes(), b"old-second")
        self.assertCountEqual(self.root.iterdir(), [self.first, self.second])

    def test_failed_restore_preserves_backup_and_continues_rollback(self):
        self.first.write_bytes(b"old-first")
        self.second.write_bytes(b"old-second")
        real_replace = os.replace

        def deny_second(source, destination):
            if destination == self.second:
                if Path(source).read_bytes() == b"old-second":
                    raise PermissionError("restore denied")
                raise OSError("publication denied")
            real_replace(source, destination)

        with patch("durable_file.publication.os.replace", deny_second):
            with self.assertRaisesRegex(OSError, "publication denied") as failure:
                replace_file_group({self.first: b"new-first", self.second: b"new-second"})
        self.assertEqual(self.first.read_bytes(), b"old-first")
        (backup,) = set(self.root.iterdir()) - {self.first}
        self.assertEqual(backup.read_bytes(), b"old-second")
        notes = "\n".join(failure.exception.__notes__)
        self.assertIn(str(backup), notes)
        self.assertIn("restore denied", notes)

    def test_create_group_never_overwrites_a_competing_writer(self):
        with self.assertRaises(FileExistsError):
            with create_new_output_group(self.first, self.second) as (one, two):
                one.write_bytes(b"one")
                two.write_bytes(b"two")
                self.second.write_bytes(b"somebody else")
        self.assertEqual(self.second.read_bytes(), b"somebody else")
        self.assertEqual(list(self.root.iterdir()), [self.second])

    def test_create_group_rejects_dangling_symlink(self):
        try:
            self.first.symlink_to(self.second)
        except OSError as error:
            self.skipTest(f"symlinks unavailable: {error}")
        with self.assertRaises(FileExistsError):
            with create_new_output_group(self.first):
                self.fail("destination already exists")
        self.assertTrue(self.first.is_symlink())

    def test_create_group_rolls_back_after_actual_partial_publication(self):
        with self.assertRaises(FileNotFoundError):
            with create_new_output_group(self.first, self.second) as (one, two):
                one.write_bytes(b"one")
                two.unlink()
        self.assertEqual(list(self.root.iterdir()), [])

    def test_create_group_preserves_a_replacement_during_rollback(self):
        real_link = os.link

        def replace_before_failure(source, destination):
            if destination == self.second:
                competing = self.root / "competing"
                competing.write_bytes(b"other writer")
                os.replace(competing, self.first)
                raise OSError("second failed")
            real_link(source, destination)

        with patch("durable_file.publication.os.link", replace_before_failure):
            with self.assertRaisesRegex(OSError, "second failed"):
                with create_new_output_group(self.first, self.second) as (one, two):
                    one.write_bytes(b"one")
                    two.write_bytes(b"two")
        self.assertEqual(self.first.read_bytes(), b"other writer")
        self.assertEqual(list(self.root.iterdir()), [self.first])

    def test_create_group_fails_closed_without_hard_links(self):
        with patch("durable_file.publication.os.link", side_effect=OSError("unsupported")):
            with self.assertRaisesRegex(OSError, "unsupported"):
                with create_new_output_group(self.first) as (one,):
                    one.write_bytes(b"one")
        self.assertEqual(list(self.root.iterdir()), [])

    def test_cleanup_error_preserves_producer_exception(self):
        with patch.object(Path, "unlink", side_effect=PermissionError("cleanup failed")):
            with self.assertRaisesRegex(RuntimeError, "producer failed") as failure:
                with atomic_output_path(self.first) as staged:
                    raise RuntimeError("producer failed")
        self.assertIn("cleanup failed", failure.exception.__notes__[0])
        self.assertIn(str(staged), failure.exception.__notes__[0])
        self.assertFalse(self.first.exists())

    def test_create_group_publishes_only_on_success(self):
        with create_new_output_group(self.first, self.second) as (one, two):
            one.write_bytes(b"one")
            two.write_bytes(b"two")
            self.assertFalse(self.first.exists())
            self.assertFalse(self.second.exists())
        self.assertEqual(self.first.read_bytes(), b"one")
        self.assertEqual(self.second.read_bytes(), b"two")
        self.assertCountEqual(self.root.iterdir(), [self.first, self.second])


if __name__ == "__main__":
    unittest.main()
