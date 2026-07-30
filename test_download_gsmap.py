"""Unit tests for download_gsmap.py. No network access is used."""

import ftplib
import io
import tempfile
import threading
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import date
from pathlib import Path
from unittest import mock

import download_gsmap as dg


def gsmap_name(day, hour, suffix="v8.0000.1"):
    return f"gsmap_mvk.{day:%Y%m%d}.{hour:02d}00.{suffix}.nc"


class FakeNetrc:
    def __init__(self, password):
        self.password = password

    def authenticators(self, host):
        return ("rainmap", None, self.password)


class MemoryFTP:
    """Small FTP test double backed by a mapping of remote path to bytes."""

    def __init__(
        self,
        remote_data,
        *,
        rest_supported=True,
        interrupt_once=False,
        permanent_retrieval_error=None,
    ):
        self.remote_data = remote_data
        self.rest_supported = rest_supported
        self.interrupt_once = interrupt_once
        self.permanent_retrieval_error = permanent_retrieval_error
        self.interrupted = False
        self.rest_offsets = []
        self.closed = False
        self.lock = threading.Lock()

    def voidcmd(self, command):
        return "200 OK"

    def size(self, remote_path):
        return len(self.remote_data[remote_path])

    def retrbinary(self, command, callback, blocksize=8192, rest=None):
        remote_path = command.removeprefix("RETR ")
        if self.permanent_retrieval_error:
            raise ftplib.error_perm(self.permanent_retrieval_error)
        if rest and not self.rest_supported:
            raise ftplib.error_perm("502 REST is not implemented")
        offset = rest or 0
        self.rest_offsets.append(offset)
        payload = self.remote_data[remote_path][offset:]
        if self.interrupt_once and not self.interrupted:
            self.interrupted = True
            split = max(1, len(payload) // 2)
            callback(payload[:split])
            raise ftplib.error_temp("421 simulated disconnect")
        for index in range(0, len(payload), max(1, blocksize)):
            callback(payload[index : index + blocksize])
        return "226 complete"

    def close(self):
        self.closed = True

    def quit(self):
        self.closed = True
        return "221 goodbye"


class DateAndDiscoveryTests(unittest.TestCase):
    def test_inclusive_date_range_and_leap_day(self):
        days = list(
            dg.iter_dates(date(2020, 2, 28), date(2020, 3, 1))
        )
        self.assertEqual(
            days,
            [date(2020, 2, 28), date(2020, 2, 29), date(2020, 3, 1)],
        )

    def test_year_boundary_paths_are_flattened(self):
        root = Path("/data/gsmap")
        first = dg.RemoteFile(date(2020, 12, 31), "first.nc")
        second = dg.RemoteFile(date(2021, 1, 1), "second.nc")
        self.assertEqual(first.final_path(root), root / "2020" / "first.nc")
        self.assertEqual(second.final_path(root), root / "2021" / "second.nc")

    def test_daily_discovery_selects_exactly_24_files(self):
        day = date(2020, 1, 1)
        names = [gsmap_name(day, hour) for hour in range(24)]
        names += ["README", "gsmap_gauge.20200101.0000.v8.0000.1.nc"]
        files, missing, failed = dg.select_daily_files(day, names)
        self.assertEqual(len(files), 24)
        self.assertFalse(missing)
        self.assertFalse(failed)

    def test_daily_discovery_handles_paths_missing_and_duplicates(self):
        day = date(2020, 1, 1)
        names = [
            f"/some/path/{gsmap_name(day, hour)}"
            for hour in range(1, 24)
        ]
        names += [
            gsmap_name(day, 1, "v8.0001.1"),
            "gsmap_mvk.20200101.2400.v8.0000.1.nc",
        ]
        files, missing, failed = dg.select_daily_files(day, names)
        self.assertEqual(len(files), 22)
        self.assertEqual([issue.label for issue in missing], ["2020-01-01 00:00"])
        self.assertEqual([issue.label for issue in failed], ["2020-01-01 01:00"])

    def test_invalid_date_and_worker_values(self):
        with self.assertRaises(Exception):
            dg.parse_iso_date("2020/01/01")
        with self.assertRaises(Exception):
            dg.worker_count("0")
        with self.assertRaises(Exception):
            dg.worker_count("9")


class CredentialTests(unittest.TestCase):
    def test_environment_has_precedence(self):
        password = dg.resolve_password(
            environ={dg.PASSWORD_ENV_VAR: "from-env"},
            netrc_loader=lambda: self.fail("netrc should not be read"),
            prompt=lambda _: self.fail("prompt should not be called"),
        )
        self.assertEqual(password, "from-env")

    def test_netrc_is_second(self):
        password = dg.resolve_password(
            environ={},
            netrc_loader=lambda: FakeNetrc("from-netrc"),
            prompt=lambda _: self.fail("prompt should not be called"),
        )
        self.assertEqual(password, "from-netrc")

    def test_hidden_prompt_is_last(self):
        password = dg.resolve_password(
            environ={},
            netrc_loader=lambda: FakeNetrc(None),
            prompt=lambda _: "from-prompt",
            stdin_isatty=lambda: True,
        )
        self.assertEqual(password, "from-prompt")

    def test_noninteractive_missing_password_fails(self):
        with self.assertRaises(dg.CredentialError):
            dg.resolve_password(
                environ={},
                netrc_loader=lambda: FakeNetrc(None),
                stdin_isatty=lambda: False,
            )


class TransferTests(unittest.TestCase):
    def make_session(self, fake, retries=2):
        return dg.RetryingFTP(
            dg.ConnectionConfig("rainmap", "secret"),
            retries=retries,
            connector=lambda _: fake,
            sleeper=lambda _: None,
            reporter=lambda _: None,
        )

    def test_complete_file_is_skipped_and_stale_part_removed(self):
        day = date(2020, 1, 1)
        remote = dg.RemoteFile(day, gsmap_name(day, 0))
        payload = b"complete payload"
        fake = MemoryFTP({remote.remote_path: payload})
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            final = remote.final_path(root)
            final.parent.mkdir()
            final.write_bytes(payload)
            part = final.with_name(final.name + ".part")
            part.write_bytes(b"stale")
            result = dg.transfer_file(remote, root, self.make_session(fake))
            self.assertEqual(result.status, "skipped")
            self.assertEqual(final.read_bytes(), payload)
            self.assertFalse(part.exists())
            self.assertEqual(fake.rest_offsets, [])

    def test_partial_file_resumes(self):
        day = date(2020, 1, 1)
        remote = dg.RemoteFile(day, gsmap_name(day, 1))
        payload = b"0123456789"
        fake = MemoryFTP({remote.remote_path: payload})
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            final = remote.final_path(root)
            final.parent.mkdir()
            part = final.with_name(final.name + ".part")
            part.write_bytes(payload[:4])
            result = dg.transfer_file(remote, root, self.make_session(fake))
            self.assertEqual(result.status, "resumed")
            self.assertEqual(final.read_bytes(), payload)
            self.assertEqual(fake.rest_offsets, [4])

    def test_unsupported_rest_restarts_from_zero(self):
        day = date(2020, 1, 1)
        remote = dg.RemoteFile(day, gsmap_name(day, 2))
        payload = b"abcdefghij"
        fake = MemoryFTP(
            {remote.remote_path: payload},
            rest_supported=False,
        )
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            final = remote.final_path(root)
            final.parent.mkdir()
            final.with_name(final.name + ".part").write_bytes(payload[:3])
            result = dg.transfer_file(remote, root, self.make_session(fake))
            self.assertEqual(result.status, "downloaded")
            self.assertEqual(final.read_bytes(), payload)
            self.assertEqual(fake.rest_offsets, [0])

    def test_transient_disconnect_reconnects_and_resumes(self):
        day = date(2020, 1, 1)
        remote = dg.RemoteFile(day, gsmap_name(day, 3))
        payload = b"retry-this-transfer"
        fake = MemoryFTP(
            {remote.remote_path: payload},
            interrupt_once=True,
        )
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            result = dg.transfer_file(remote, root, self.make_session(fake))
            self.assertEqual(result.status, "resumed")
            self.assertEqual(remote.final_path(root).read_bytes(), payload)
            self.assertEqual(fake.rest_offsets[0], 0)
            self.assertGreater(fake.rest_offsets[1], 0)

    def test_failed_replacement_preserves_existing_final_file(self):
        day = date(2020, 1, 1)
        remote = dg.RemoteFile(day, gsmap_name(day, 4))
        payload = b"new and longer"
        fake = MemoryFTP(
            {remote.remote_path: payload},
            permanent_retrieval_error="550 unavailable",
        )
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            final = remote.final_path(root)
            final.parent.mkdir()
            final.write_bytes(b"old")
            with self.assertRaises(ftplib.error_perm):
                dg.transfer_file(remote, root, self.make_session(fake))
            self.assertEqual(final.read_bytes(), b"old")

    def test_multiworker_downloads_have_distinct_destinations(self):
        day = date(2020, 1, 1)
        files = [
            dg.RemoteFile(day, gsmap_name(day, hour)) for hour in range(4)
        ]
        remote_data = {
            remote.remote_path: f"payload-{index}".encode()
            for index, remote in enumerate(files)
        }

        def connector(_):
            return MemoryFTP(remote_data)

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            results = dg.run_transfers(
                files,
                root,
                dg.ConnectionConfig("rainmap", "secret"),
                workers=2,
                retries=0,
                connector=connector,
                sleeper=lambda _: None,
                reporter=lambda _: None,
            )
            self.assertEqual(len(results), 4)
            self.assertTrue(
                all(result.status == "downloaded" for result in results)
            )
            for index, remote in enumerate(files):
                self.assertEqual(
                    remote.final_path(root).read_bytes(),
                    f"payload-{index}".encode(),
                )

    def test_authentication_failure_stops_worker_bucket(self):
        day = date(2020, 1, 1)
        files = [
            dg.RemoteFile(day, gsmap_name(day, hour)) for hour in range(3)
        ]
        connection_attempts = []

        def connector(_):
            connection_attempts.append(1)
            raise dg.AuthenticationError("bad credentials")

        with tempfile.TemporaryDirectory() as temporary:
            results = dg.run_transfers(
                files,
                Path(temporary),
                dg.ConnectionConfig("rainmap", "wrong"),
                workers=1,
                retries=5,
                connector=connector,
                sleeper=lambda _: None,
                reporter=lambda _: None,
            )
        self.assertEqual(len(connection_attempts), 1)
        self.assertEqual(len(results), 3)
        self.assertTrue(all(result.status == "failed" for result in results))


class CliTests(unittest.TestCase):
    def test_dry_run_exit_status_reflects_missing_files(self):
        day = date(2020, 1, 1)
        remote = dg.RemoteFile(day, gsmap_name(day, 0))
        discovery = dg.DiscoveryOutcome(
            files=[remote],
            missing=[dg.DiscoveryIssue("2020-01-01 01:00", "missing")],
        )
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "not-created"
            with mock.patch.object(dg, "resolve_password", return_value="secret"):
                with mock.patch.object(
                    dg, "discover_files", return_value=discovery
                ):
                    with redirect_stdout(io.StringIO()), redirect_stderr(
                        io.StringIO()
                    ):
                        status = dg.main(
                            [
                                "--start-date",
                                "2020-01-01",
                                "--end-date",
                                "2020-01-01",
                                "--output-dir",
                                str(output),
                                "--dry-run",
                            ]
                        )
            self.assertEqual(status, 1)
            self.assertFalse(output.exists())

    def test_reversed_date_range_is_rejected(self):
        with redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as raised:
                dg.main(
                    [
                        "--start-date",
                        "2020-01-02",
                        "--end-date",
                        "2020-01-01",
                        "--output-dir",
                        "/tmp/unused",
                    ]
                )
        self.assertEqual(raised.exception.code, 2)


if __name__ == "__main__":
    unittest.main()
