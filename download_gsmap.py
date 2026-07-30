#!/usr/bin/env python3
"""Download hourly GSMaP v8 NetCDF files from JAXA's FTP archive."""

from __future__ import annotations

import argparse
import concurrent.futures
import contextlib
import ftplib
import getpass
import netrc
import os
import re
import socket
import ssl
import sys
import time
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path, PurePosixPath
from typing import (
    Callable,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
    TypeVar,
)


FTP_HOST = "hokusai.eorc.jaxa.jp"
FTP_PORT = 21
REMOTE_ROOT = "/standard/v8/netcdf"
DEFAULT_USERNAME = "rainmap"
PASSWORD_ENV_VAR = "GSMAP_FTP_PASSWORD"
DEFAULT_BLOCK_SIZE = 1024 * 1024
MAX_WORKERS = 8


class CredentialError(RuntimeError):
    """Credentials could not be obtained safely."""


class AuthenticationError(RuntimeError):
    """The FTP server rejected the supplied credentials."""


class LocalFileError(RuntimeError):
    """A local filesystem operation failed."""


class IncompleteTransfer(RuntimeError):
    """A nominally completed transfer has the wrong local size."""


class RestNotSupported(RuntimeError):
    """The FTP server rejected a requested restart offset."""


class RetryExhausted(RuntimeError):
    """A retryable operation continued to fail."""

    def __init__(self, operation: str, cause: BaseException) -> None:
        super().__init__(f"{operation}: {cause}")
        self.operation = operation
        self.cause = cause


@dataclass(frozen=True)
class ConnectionConfig:
    username: str
    password: str = field(repr=False)
    timeout: float = 60.0
    tls: bool = False


@dataclass(frozen=True)
class RemoteFile:
    day: date
    name: str

    @property
    def remote_directory(self) -> str:
        return f"{REMOTE_ROOT}/{self.day:%Y/%m/%d}"

    @property
    def remote_path(self) -> str:
        return f"{self.remote_directory}/{self.name}"

    def final_path(self, output_root: Path) -> Path:
        return output_root / f"{self.day:%Y}" / self.name


@dataclass(frozen=True)
class DiscoveryIssue:
    label: str
    message: str


@dataclass
class DiscoveryOutcome:
    files: List[RemoteFile] = field(default_factory=list)
    missing: List[DiscoveryIssue] = field(default_factory=list)
    failed: List[DiscoveryIssue] = field(default_factory=list)


@dataclass(frozen=True)
class TransferResult:
    remote_file: RemoteFile
    status: str
    bytes_transferred: int = 0
    message: str = ""


@dataclass
class RunSummary:
    requested: int
    discovered: int = 0
    downloaded: int = 0
    resumed: int = 0
    skipped: int = 0
    missing: int = 0
    failed: int = 0
    bytes_transferred: int = 0

    def add_transfer(self, result: TransferResult) -> None:
        if result.status == "downloaded":
            self.downloaded += 1
        elif result.status == "resumed":
            self.resumed += 1
        elif result.status == "skipped":
            self.skipped += 1
        elif result.status == "failed":
            self.failed += 1
        else:
            raise ValueError(f"Unknown transfer status: {result.status}")
        self.bytes_transferred += result.bytes_transferred

    @property
    def exit_code(self) -> int:
        return 1 if self.missing or self.failed else 0


T = TypeVar("T")
Reporter = Callable[[str], None]
Connector = Callable[[ConnectionConfig], ftplib.FTP]


def stderr_reporter(message: str) -> None:
    print(message, file=sys.stderr, flush=True)


def stdout_reporter(message: str) -> None:
    print(message, flush=True)


def parse_iso_date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"{value!r} is not a valid date; use YYYY-MM-DD"
        ) from exc


def worker_count(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("--workers must be an integer") from exc
    if not 1 <= parsed <= MAX_WORKERS:
        raise argparse.ArgumentTypeError(
            f"--workers must be between 1 and {MAX_WORKERS}"
        )
    return parsed


def nonnegative_integer(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("value must be an integer") from exc
    if parsed < 0:
        raise argparse.ArgumentTypeError("value must be zero or greater")
    return parsed


def positive_float(value: str) -> float:
    try:
        parsed = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("value must be a number") from exc
    if parsed <= 0:
        raise argparse.ArgumentTypeError("value must be greater than zero")
    return parsed


def iter_dates(start: date, end: date) -> Iterable[date]:
    current = start
    while current <= end:
        yield current
        current += timedelta(days=1)


def resolve_password(
    host: str = FTP_HOST,
    environ: Optional[Mapping[str, str]] = None,
    netrc_loader: Optional[Callable[[], netrc.netrc]] = None,
    prompt: Optional[Callable[[str], str]] = None,
    stdin_isatty: Optional[Callable[[], bool]] = None,
) -> str:
    """Resolve a password from the environment, netrc, or a hidden prompt."""

    environment = os.environ if environ is None else environ
    password = environment.get(PASSWORD_ENV_VAR)
    if password:
        return password

    loader = netrc.netrc if netrc_loader is None else netrc_loader
    try:
        authenticators = loader().authenticators(host)
    except FileNotFoundError:
        authenticators = None
    except netrc.NetrcParseError as exc:
        line = f" near line {exc.lineno}" if exc.lineno else ""
        raise CredentialError(
            f"Could not parse ~/.netrc{line}; check its syntax and permissions."
        ) from exc
    except OSError as exc:
        detail = exc.strerror or type(exc).__name__
        raise CredentialError(f"Could not read ~/.netrc: {detail}") from exc

    if authenticators and authenticators[2]:
        return authenticators[2]

    isatty = sys.stdin.isatty if stdin_isatty is None else stdin_isatty
    if not isatty():
        raise CredentialError(
            f"No password found. Set {PASSWORD_ENV_VAR} or configure ~/.netrc."
        )

    password_prompt = getpass.getpass if prompt is None else prompt
    password = password_prompt(f"FTP password for {host}: ")
    if not password:
        raise CredentialError("No FTP password was supplied.")
    return password


def ftp_status_code(exc: BaseException) -> Optional[str]:
    match = re.match(r"^\s*(\d{3})", str(exc))
    return match.group(1) if match else None


def connect_ftp(config: ConnectionConfig) -> ftplib.FTP:
    """Create, authenticate, and configure one passive FTP connection."""

    if config.tls:
        ftp: ftplib.FTP = ftplib.FTP_TLS(
            timeout=config.timeout,
            context=ssl.create_default_context(),
        )
    else:
        ftp = ftplib.FTP(timeout=config.timeout)

    try:
        ftp.connect(FTP_HOST, FTP_PORT, timeout=config.timeout)
        ftp.login(config.username, config.password)
        ftp.set_pasv(True)
        if config.tls:
            assert isinstance(ftp, ftplib.FTP_TLS)
            ftp.prot_p()
        return ftp
    except ftplib.error_perm as exc:
        with contextlib.suppress(Exception):
            ftp.close()
        if ftp_status_code(exc) == "530":
            raise AuthenticationError(
                "FTP authentication failed; verify the username and password."
            ) from exc
        raise
    except Exception:
        with contextlib.suppress(Exception):
            ftp.close()
        raise


class RetryingFTP:
    """Maintain one FTP session and reconnect around transient failures."""

    _TRANSIENT_ERRORS: Tuple[type, ...] = (
        ftplib.error_temp,
        ftplib.error_reply,
        ftplib.error_proto,
        socket.timeout,
        TimeoutError,
        EOFError,
        ConnectionError,
        OSError,
        IncompleteTransfer,
    )

    def __init__(
        self,
        config: ConnectionConfig,
        retries: int,
        connector: Connector = connect_ftp,
        sleeper: Callable[[float], None] = time.sleep,
        reporter: Reporter = stderr_reporter,
    ) -> None:
        self.config = config
        self.retries = retries
        self.connector = connector
        self.sleeper = sleeper
        self.reporter = reporter
        self._ftp: Optional[ftplib.FTP] = None

    def _connection(self) -> ftplib.FTP:
        if self._ftp is None:
            self._ftp = self.connector(self.config)
        return self._ftp

    def invalidate(self) -> None:
        if self._ftp is not None:
            with contextlib.suppress(Exception):
                self._ftp.close()
        self._ftp = None

    def close(self) -> None:
        if self._ftp is not None:
            try:
                self._ftp.quit()
            except Exception:
                with contextlib.suppress(Exception):
                    self._ftp.close()
        self._ftp = None

    def execute(self, operation: Callable[[ftplib.FTP], T], label: str) -> T:
        for retry_number in range(self.retries + 1):
            try:
                return operation(self._connection())
            except ftplib.error_perm:
                raise
            except self._TRANSIENT_ERRORS as exc:
                self.invalidate()
                if retry_number >= self.retries:
                    raise RetryExhausted(label, exc) from exc
                delay = min(2**retry_number, 30)
                self.reporter(
                    f"[retry {retry_number + 1}/{self.retries}] "
                    f"{label}: {exc}; waiting {delay}s"
                )
                self.sleeper(delay)
        raise AssertionError("unreachable")


def daily_remote_directory(day: date) -> str:
    return f"{REMOTE_ROOT}/{day:%Y/%m/%d}"


def select_daily_files(
    day: date, listed_names: Sequence[str]
) -> Tuple[List[RemoteFile], List[DiscoveryIssue], List[DiscoveryIssue]]:
    """Select exactly one v8 NetCDF file for each hour in a daily listing."""

    day_text = day.strftime("%Y%m%d")
    pattern = re.compile(
        rf"^gsmap_mvk\.{day_text}\.(?P<hour>\d{{2}})00\.v8(?:\.[^.]+)+\.nc$"
    )
    by_hour: Dict[int, set] = {hour: set() for hour in range(24)}

    for listed_name in listed_names:
        name = PurePosixPath(listed_name).name
        match = pattern.match(name)
        if not match:
            continue
        hour = int(match.group("hour"))
        if 0 <= hour <= 23:
            by_hour[hour].add(name)

    files: List[RemoteFile] = []
    missing: List[DiscoveryIssue] = []
    failed: List[DiscoveryIssue] = []
    for hour in range(24):
        label = f"{day:%Y-%m-%d} {hour:02d}:00"
        names = sorted(by_hour[hour])
        if not names:
            missing.append(DiscoveryIssue(label, "no matching v8 NetCDF file"))
        elif len(names) > 1:
            failed.append(
                DiscoveryIssue(
                    label,
                    "multiple matching files: " + ", ".join(names),
                )
            )
        else:
            files.append(RemoteFile(day=day, name=names[0]))
    return files, missing, failed


def discover_files(
    days: Sequence[date],
    session: RetryingFTP,
    reporter: Reporter = stdout_reporter,
) -> DiscoveryOutcome:
    outcome = DiscoveryOutcome()

    for day in days:
        remote_directory = daily_remote_directory(day)

        def list_directory(ftp: ftplib.FTP) -> List[str]:
            ftp.cwd(remote_directory)
            return ftp.nlst()

        try:
            names = session.execute(
                list_directory, f"list {remote_directory}"
            )
        except ftplib.error_perm as exc:
            code = ftp_status_code(exc)
            target = outcome.missing if code == "550" else outcome.failed
            description = (
                "remote day directory is unavailable"
                if code == "550"
                else f"FTP error while listing directory: {exc}"
            )
            for hour in range(24):
                target.append(
                    DiscoveryIssue(
                        f"{day:%Y-%m-%d} {hour:02d}:00", description
                    )
                )
            reporter(f"[{('missing' if code == '550' else 'failed')}] {day}: {description}")
            continue
        except RetryExhausted as exc:
            description = str(exc)
            for hour in range(24):
                outcome.failed.append(
                    DiscoveryIssue(
                        f"{day:%Y-%m-%d} {hour:02d}:00", description
                    )
                )
            reporter(f"[failed] {day}: {description}")
            continue

        files, missing, failed = select_daily_files(day, names)
        outcome.files.extend(files)
        outcome.missing.extend(missing)
        outcome.failed.extend(failed)
        reporter(
            f"[discovered] {day}: {len(files)}/24 files"
            + (
                f", {len(missing)} missing, {len(failed)} ambiguous"
                if missing or failed
                else ""
            )
        )
        for issue in missing:
            reporter(f"[missing] {issue.label}: {issue.message}")
        for issue in failed:
            reporter(f"[failed] {issue.label}: {issue.message}")

    return outcome


def try_remote_size(ftp: ftplib.FTP, remote_path: str) -> Optional[int]:
    """Return the remote size, or None when the server does not provide SIZE."""

    try:
        ftp.voidcmd("TYPE I")
        return ftp.size(remote_path)
    except ftplib.error_perm as exc:
        if ftp_status_code(exc) in {"500", "501", "502", "504", "550"}:
            return None
        raise


def local_size(path: Path) -> Optional[int]:
    try:
        return path.stat().st_size
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise LocalFileError(f"Could not inspect {path}: {exc}") from exc


def truncate_file(path: Path) -> None:
    try:
        with path.open("wb"):
            pass
    except OSError as exc:
        raise LocalFileError(f"Could not reset {path}: {exc}") from exc


def replace_file(source: Path, destination: Path) -> None:
    try:
        os.replace(str(source), str(destination))
    except OSError as exc:
        raise LocalFileError(
            f"Could not replace {destination} with {source}: {exc}"
        ) from exc


def remove_file_if_present(path: Path) -> None:
    try:
        path.unlink()
    except FileNotFoundError:
        pass
    except OSError as exc:
        raise LocalFileError(f"Could not remove stale partial file {path}: {exc}") from exc


def rest_was_rejected(exc: ftplib.error_perm) -> bool:
    return ftp_status_code(exc) in {"500", "501", "502", "504", "550"}


def transfer_file(
    remote_file: RemoteFile,
    output_root: Path,
    session: RetryingFTP,
) -> TransferResult:
    final_path = remote_file.final_path(output_root)
    part_path = final_path.with_name(final_path.name + ".part")

    try:
        final_path.parent.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise LocalFileError(
            f"Could not create destination directory {final_path.parent}: {exc}"
        ) from exc

    remote_size = session.execute(
        lambda ftp: try_remote_size(ftp, remote_file.remote_path),
        f"size {remote_file.name}",
    )

    final_size = local_size(final_path)
    if (
        remote_size is not None
        and final_size is not None
        and final_size == remote_size
    ):
        remove_file_if_present(part_path)
        return TransferResult(remote_file, "skipped")

    part_size = local_size(part_path)
    if remote_size is not None and part_size is not None:
        if part_size == remote_size:
            replace_file(part_path, final_path)
            return TransferResult(remote_file, "resumed")
        if part_size > remote_size:
            truncate_file(part_path)

    bytes_transferred = [0]
    used_successful_resume = [False]

    def retrieve_once(ftp: ftplib.FTP, allow_resume: bool) -> None:
        current_size = local_size(part_path) or 0
        if remote_size is not None and current_size > remote_size:
            truncate_file(part_path)
            current_size = 0
        if not allow_resume and current_size:
            truncate_file(part_path)
            current_size = 0

        mode = "ab" if current_size else "wb"

        def write_block(block: bytes) -> None:
            try:
                output.write(block)
            except OSError as exc:
                raise LocalFileError(
                    f"Could not write to {part_path}: {exc}"
                ) from exc
            bytes_transferred[0] += len(block)

        try:
            with part_path.open(mode) as output:
                try:
                    ftp.retrbinary(
                        f"RETR {remote_file.remote_path}",
                        write_block,
                        blocksize=DEFAULT_BLOCK_SIZE,
                        rest=current_size if current_size else None,
                    )
                except ftplib.error_perm as exc:
                    if current_size and rest_was_rejected(exc):
                        raise RestNotSupported(str(exc)) from exc
                    raise
        except LocalFileError:
            raise
        except OSError as exc:
            raise LocalFileError(f"Could not open {part_path}: {exc}") from exc

        if current_size:
            used_successful_resume[0] = True
        completed_size = local_size(part_path)
        if remote_size is not None and completed_size != remote_size:
            raise IncompleteTransfer(
                f"{remote_file.name} has {completed_size} bytes locally; "
                f"expected {remote_size}"
            )

    try:
        session.execute(
            lambda ftp: retrieve_once(ftp, allow_resume=True),
            f"download {remote_file.name}",
        )
    except RestNotSupported:
        truncate_file(part_path)
        session.reporter(
            f"[restart] {remote_file.name}: server does not support FTP REST"
        )
        session.execute(
            lambda ftp: retrieve_once(ftp, allow_resume=False),
            f"download {remote_file.name} from the beginning",
        )

    replace_file(part_path, final_path)
    status = "resumed" if used_successful_resume[0] else "downloaded"
    return TransferResult(
        remote_file,
        status,
        bytes_transferred=bytes_transferred[0],
    )


def transfer_worker(
    remote_files: Sequence[RemoteFile],
    output_root: Path,
    connection_config: ConnectionConfig,
    retries: int,
    connector: Connector,
    sleeper: Callable[[float], None],
    reporter: Reporter,
) -> List[TransferResult]:
    session = RetryingFTP(
        connection_config,
        retries=retries,
        connector=connector,
        sleeper=sleeper,
        reporter=reporter,
    )
    results: List[TransferResult] = []
    try:
        for index, remote_file in enumerate(remote_files):
            try:
                result = transfer_file(remote_file, output_root, session)
            except AuthenticationError as exc:
                result = TransferResult(
                    remote_file,
                    "failed",
                    message=str(exc),
                )
                results.append(result)
                reporter(f"[failed] {remote_file.name}: {result.message}")
                for pending_file in remote_files[index + 1 :]:
                    pending_result = TransferResult(
                        pending_file,
                        "failed",
                        message=(
                            "not attempted after FTP authentication failed: "
                            f"{exc}"
                        ),
                    )
                    results.append(pending_result)
                    reporter(
                        f"[failed] {pending_file.name}: "
                        f"{pending_result.message}"
                    )
                break
            except (
                ftplib.error_perm,
                RetryExhausted,
                LocalFileError,
            ) as exc:
                result = TransferResult(
                    remote_file,
                    "failed",
                    message=str(exc),
                )
            results.append(result)
            if result.status == "failed":
                reporter(f"[failed] {remote_file.name}: {result.message}")
            else:
                reporter(f"[{result.status}] {remote_file.name}")
    finally:
        session.close()
    return results


def run_transfers(
    remote_files: Sequence[RemoteFile],
    output_root: Path,
    connection_config: ConnectionConfig,
    workers: int,
    retries: int,
    connector: Connector = connect_ftp,
    sleeper: Callable[[float], None] = time.sleep,
    reporter: Reporter = stdout_reporter,
) -> List[TransferResult]:
    if not remote_files:
        return []

    worker_total = min(workers, len(remote_files))
    buckets: List[List[RemoteFile]] = [
        list(remote_files[index::worker_total]) for index in range(worker_total)
    ]
    results: List[TransferResult] = []

    if worker_total == 1:
        return transfer_worker(
            buckets[0],
            output_root,
            connection_config,
            retries,
            connector,
            sleeper,
            reporter,
        )

    with concurrent.futures.ThreadPoolExecutor(
        max_workers=worker_total,
        thread_name_prefix="gsmap-ftp",
    ) as executor:
        futures = [
            executor.submit(
                transfer_worker,
                bucket,
                output_root,
                connection_config,
                retries,
                connector,
                sleeper,
                reporter,
            )
            for bucket in buckets
        ]
        for future in concurrent.futures.as_completed(futures):
            results.extend(future.result())
    return results


def format_bytes(byte_count: int) -> str:
    value = float(byte_count)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if value < 1024.0 or unit == "TiB":
            return f"{value:.1f} {unit}"
        value /= 1024.0
    raise AssertionError("unreachable")


def print_summary(summary: RunSummary, dry_run: bool = False) -> None:
    heading = "Dry-run summary" if dry_run else "Transfer summary"
    print(f"\n{heading}")
    print(f"  Requested:   {summary.requested}")
    print(f"  Discovered:  {summary.discovered}")
    if not dry_run:
        print(f"  Downloaded:  {summary.downloaded}")
        print(f"  Resumed:     {summary.resumed}")
        print(f"  Skipped:     {summary.skipped}")
        print(f"  Transferred: {format_bytes(summary.bytes_transferred)}")
    print(f"  Missing:     {summary.missing}")
    print(f"  Failed:      {summary.failed}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Download an inclusive date range of hourly GSMaP v8 NetCDF files "
            "into year-level directories."
        )
    )
    parser.add_argument(
        "--start-date",
        required=True,
        type=parse_iso_date,
        help="first date to download, inclusive (YYYY-MM-DD)",
    )
    parser.add_argument(
        "--end-date",
        required=True,
        type=parse_iso_date,
        help="last date to download, inclusive (YYYY-MM-DD)",
    )
    parser.add_argument(
        "--output-dir",
        required=True,
        type=Path,
        help="destination root; files are written beneath YYYY/",
    )
    parser.add_argument(
        "--username",
        default=DEFAULT_USERNAME,
        help=f"FTP username (default: {DEFAULT_USERNAME})",
    )
    parser.add_argument(
        "--workers",
        type=worker_count,
        default=1,
        help=f"simultaneous FTP connections, 1-{MAX_WORKERS} (default: 1)",
    )
    parser.add_argument(
        "--retries",
        type=nonnegative_integer,
        default=5,
        help="retries after the first attempt (default: 5)",
    )
    parser.add_argument(
        "--timeout",
        type=positive_float,
        default=60.0,
        help="FTP socket timeout in seconds (default: 60)",
    )
    parser.add_argument(
        "--tls",
        action="store_true",
        help="require explicit FTPS and encrypted data transfers",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="discover and report remote files without downloading",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.start_date > args.end_date:
        parser.error("--start-date must be on or before --end-date")

    try:
        password = resolve_password()
    except CredentialError as exc:
        parser.error(str(exc))

    connection_config = ConnectionConfig(
        username=args.username,
        password=password,
        timeout=args.timeout,
        tls=args.tls,
    )
    days = list(iter_dates(args.start_date, args.end_date))
    summary = RunSummary(requested=len(days) * 24)

    if not args.tls:
        stderr_reporter(
            "WARNING: plain FTP does not encrypt credentials or data. "
            "Use --tls only if the server supports explicit FTPS."
        )

    discovery_session = RetryingFTP(
        connection_config,
        retries=args.retries,
    )
    try:
        discovery = discover_files(days, discovery_session)
    except (AuthenticationError, ftplib.error_perm, RetryExhausted) as exc:
        stderr_reporter(f"Fatal FTP error during discovery: {exc}")
        return 1
    finally:
        discovery_session.close()

    summary.discovered = len(discovery.files)
    summary.missing = len(discovery.missing)
    summary.failed = len(discovery.failed)

    output_root = args.output_dir.expanduser()
    if args.dry_run:
        for remote_file in discovery.files:
            stdout_reporter(
                f"[plan] {remote_file.remote_path} -> "
                f"{remote_file.final_path(output_root)}"
            )
        print_summary(summary, dry_run=True)
        return summary.exit_code

    try:
        transfer_results = run_transfers(
            discovery.files,
            output_root,
            connection_config,
            workers=args.workers,
            retries=args.retries,
        )
    except KeyboardInterrupt:
        stderr_reporter(
            "Interrupted. Completed files are intact; rerun to resume .part files."
        )
        return 130

    for result in transfer_results:
        summary.add_transfer(result)
    print_summary(summary)
    return summary.exit_code


if __name__ == "__main__":
    raise SystemExit(main())
