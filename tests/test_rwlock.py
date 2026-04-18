"""
tests/test_rwlock.py

Tests for indexer/rwlock.py — writer-preference readers-writer lock.
"""
import threading
import time
import unittest

from indexer.rwlock import RWLock


class TestRWLockConcurrentReaders(unittest.TestCase):
    """Multiple concurrent readers must not block each other."""

    def test_multiple_readers_can_hold_lock_simultaneously(self):
        """Three reader threads must all be able to hold the read lock at once."""
        lock = RWLock()
        inside_count = [0]           # how many threads are inside the read section
        max_inside = [0]
        barrier = threading.Barrier(3)
        errors = []

        def reader():
            try:
                with lock.read_locked():
                    inside_count[0] += 1
                    if inside_count[0] > max_inside[0]:
                        max_inside[0] = inside_count[0]
                    barrier.wait(timeout=2.0)   # all three rendez-vous inside lock
                    inside_count[0] -= 1
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=reader) for _ in range(3)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=3.0)

        self.assertFalse(errors, f"Reader thread raised: {errors}")
        self.assertEqual(max_inside[0], 3, "All 3 readers should be inside simultaneously")


class TestRWLockWriterBlocksReaders(unittest.TestCase):
    """Writer blocks while readers are active."""

    def test_writer_waits_for_readers_to_finish(self):
        """A writer thread should not start writing while a reader holds the lock."""
        lock = RWLock()
        log = []
        reader_inside = threading.Event()
        reader_can_exit = threading.Event()

        def reader():
            with lock.read_locked():
                log.append("reader_start")
                reader_inside.set()
                reader_can_exit.wait(timeout=2.0)
                log.append("reader_end")

        def writer():
            reader_inside.wait(timeout=2.0)  # wait until reader is active
            with lock.write_locked():
                log.append("writer")

        r = threading.Thread(target=reader)
        w = threading.Thread(target=writer)
        r.start()
        w.start()

        # Let both threads settle; reader is in, writer is blocked
        time.sleep(0.05)
        self.assertEqual(log, ["reader_start"], "Writer should not have started yet")

        # Release the reader
        reader_can_exit.set()
        r.join(timeout=2.0)
        w.join(timeout=2.0)

        self.assertEqual(log, ["reader_start", "reader_end", "writer"],
                         "Writer should run only after reader finishes")


class TestRWLockWriterPreference(unittest.TestCase):
    """New readers must block while a writer is waiting (writer preference)."""

    def test_new_readers_blocked_when_writer_waiting(self):
        """
        Sequence:
          1. Reader A acquires read lock.
          2. Writer sets writer_waiting flag (acquires write lock, blocked by reader A).
          3. Reader B tries to acquire read lock — should block because writer is waiting.
          4. Reader A releases read lock.
          5. Writer runs (reader B is still blocked).
          6. Writer releases write lock.
          7. Reader B finally runs.
        """
        lock = RWLock()
        log = []
        reader_a_inside = threading.Event()
        reader_a_can_exit = threading.Event()
        writer_started_waiting = threading.Event()

        def reader_a():
            with lock.read_locked():
                log.append("reader_a_start")
                reader_a_inside.set()
                reader_a_can_exit.wait(timeout=3.0)
                log.append("reader_a_end")

        def writer():
            reader_a_inside.wait(timeout=2.0)
            # Signal before acquiring (so reader_b can start trying)
            writer_started_waiting.set()
            with lock.write_locked():
                log.append("writer")

        def reader_b():
            writer_started_waiting.wait(timeout=2.0)
            time.sleep(0.02)   # give writer time to set _writer_waiting flag
            with lock.read_locked():
                log.append("reader_b")

        ra = threading.Thread(target=reader_a)
        w  = threading.Thread(target=writer)
        rb = threading.Thread(target=reader_b)

        ra.start()
        w.start()
        rb.start()

        # Let threads settle; reader_a in, writer blocked, reader_b should be blocked
        time.sleep(0.1)
        # At this point neither "writer" nor "reader_b" should appear
        self.assertNotIn("writer", log)
        self.assertNotIn("reader_b", log)

        # Release reader_a
        reader_a_can_exit.set()
        ra.join(timeout=2.0)
        w.join(timeout=2.0)
        rb.join(timeout=2.0)

        # writer must appear before reader_b (writer preference enforced)
        self.assertIn("writer", log)
        self.assertIn("reader_b", log)
        writer_idx = log.index("writer")
        reader_b_idx = log.index("reader_b")
        self.assertLess(writer_idx, reader_b_idx,
                        f"Writer should precede reader_b but log={log}")


class TestRWLockContextManagers(unittest.TestCase):
    """read_locked() and write_locked() context managers work correctly."""

    def test_read_locked_context_manager(self):
        lock = RWLock()
        result = []
        with lock.read_locked():
            result.append("inside")
        result.append("outside")
        self.assertEqual(result, ["inside", "outside"])

    def test_write_locked_context_manager(self):
        lock = RWLock()
        result = []
        with lock.write_locked():
            result.append("inside")
        result.append("outside")
        self.assertEqual(result, ["inside", "outside"])

    def test_read_locked_releases_on_exception(self):
        """Read lock must be released even if the body raises."""
        lock = RWLock()
        try:
            with lock.read_locked():
                raise ValueError("oops")
        except ValueError:
            pass
        # Should be able to acquire write lock immediately (proves read was released)
        acquired = threading.Event()

        def writer():
            with lock.write_locked():
                acquired.set()

        t = threading.Thread(target=writer)
        t.start()
        t.join(timeout=1.0)
        self.assertTrue(acquired.is_set(), "Write lock should be acquirable after read exception")

    def test_write_locked_releases_on_exception(self):
        """Write lock must be released even if the body raises."""
        lock = RWLock()
        try:
            with lock.write_locked():
                raise ValueError("oops")
        except ValueError:
            pass
        # Should be able to acquire read lock immediately
        acquired = threading.Event()

        def reader():
            with lock.read_locked():
                acquired.set()

        t = threading.Thread(target=reader)
        t.start()
        t.join(timeout=1.0)
        self.assertTrue(acquired.is_set(), "Read lock should be acquirable after write exception")

    def test_state_after_read_release(self):
        """After releasing read lock, _readers should be 0."""
        lock = RWLock()
        with lock.read_locked():
            self.assertEqual(lock._readers, 1)
        self.assertEqual(lock._readers, 0)

    def test_state_after_write_release(self):
        """After releasing write lock, _writing should be False."""
        lock = RWLock()
        with lock.write_locked():
            self.assertTrue(lock._writing)
        self.assertFalse(lock._writing)


if __name__ == "__main__":
    unittest.main()
