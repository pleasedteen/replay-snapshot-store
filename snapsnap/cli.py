"""``snapsnap`` command line entry point.

Run ``snapsnap --help`` for the full command list.  All output meant for
scripting is available with ``--json``.  Exit status convention:

* ``0`` - success (including a verify/restore with zero payload errors)
* ``1`` - verify or restore found missing/corrupt payloads
* ``2`` - usage or repository error
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import asdict
from pathlib import Path
from typing import Any

from . import __version__
from .errors import SnapshotError
from .repo import Repository, VerifyReport, RestoreReport, GCReport


def _print_json(payload: Any) -> None:
    json.dump(payload, sys.stdout, sort_keys=True, default=str)
    sys.stdout.write("\n")


def _version_json(info) -> dict[str, Any]:
    return asdict(info)


def _report_json(report: VerifyReport | RestoreReport | GCReport) -> dict[str, Any]:
    data = asdict(report)
    if isinstance(report, VerifyReport):
        data["ok"] = report.ok
        data["affected_paths"] = report.affected_paths()
    if isinstance(report, RestoreReport):
        data["ok"] = report.ok
    return data


def _human_verify(report: VerifyReport) -> str:
    lines = [
        f"checked versions: {report.checked_versions}",
        f"checked files:    {report.checked_files}",
    ]
    if report.ok:
        lines.append("result: OK - all payloads present and byte-identical")
    else:
        lines.append(f"result: {len(report.errors)} problem(s):")
        for err in report.errors:
            lines.append(
                f"  - {err.version_id}:{err.relpath} "
                f"[{err.reason}] object={err.object_hash}"
            )
    return "\n".join(lines)


def _human_restore(report: RestoreReport) -> str:
    lines = [
        f"version: {report.version_id}",
        f"target:  {report.target}",
        f"restored files: {report.restored_files}",
    ]
    if report.ok:
        lines.append("result: OK")
    else:
        lines.append(f"result: {len(report.errors)} file(s) not restored:")
        for err in report.errors:
            lines.append(f"  - {err.relpath} [{err.reason}] object={err.object_hash}")
    return "\n".join(lines)


def _human_gc(report: GCReport) -> str:
    return (
        f"removed objects: {report.removed_objects}\n"
        f"freed bytes:     {report.freed_bytes}\n"
        f"kept objects:    {report.kept_objects}\n"
        f"swept tmp files: {report.swept_tmp_files}"
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="snapsnap",
        description="Local content-addressed snapshot repository.",
    )
    parser.add_argument("--version", action="version", version=__version__)
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("init", help="initialize a new repository")
    p.add_argument("repo")

    p = sub.add_parser("save", help="save a directory as a new version")
    p.add_argument("repo")
    p.add_argument("source")
    p.add_argument("--name", help="optional unique human-readable name")
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("list", help="list committed versions")
    p.add_argument("repo")
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("show", help="show the files of one version")
    p.add_argument("repo")
    p.add_argument("version")
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("delete", help="delete a version")
    p.add_argument("repo")
    p.add_argument("version")

    p = sub.add_parser("verify", help="verify payloads of one or all versions")
    p.add_argument("repo")
    p.add_argument("version", nargs="?", default=None)
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("restore", help="restore a version to a new directory")
    p.add_argument("repo")
    p.add_argument("version")
    p.add_argument("target")
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("gc", help="garbage-collect unreferenced payloads")
    p.add_argument("repo")
    p.add_argument("--json", action="store_true")

    p = sub.add_parser(
        "rebuild",
        help="rebuild the search index and compact duplicate/deleted metadata",
    )
    p.add_argument("repo")
    p.add_argument("--json", action="store_true")
    p.add_argument(
        "--index-only",
        action="store_true",
        help="legacy behaviour: rebuild only the SQLite index, keep the log",
    )
    p.add_argument(
        "--compact",
        action="store_true",
        default=True,
        help="fold duplicate manifests and drop deleted history (default)",
    )

    p = sub.add_parser(
        "compact",
        help="compact manifests and reclaim deleted history (alias of rebuild)",
    )
    p.add_argument("repo")
    p.add_argument("--json", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return _dispatch(args)
    except SnapshotError as exc:
        print(f"snapsnap: error: {exc}", file=sys.stderr)
        return 2


def _dispatch(args: argparse.Namespace) -> int:
    if args.command == "init":
        repo = Repository.init(args.repo)
        print(f"initialized repository at {Path(args.repo).resolve()}")
        repo.close()
        return 0

    repo = Repository(args.repo)
    try:
        if args.command == "save":
            info = repo.save(args.source, name=args.name)
            if args.json:
                _print_json(_version_json(info))
            else:
                print(
                    f"saved version {info.version_id}"
                    + (f" (name={info.name})" if info.name else "")
                    + f" files={info.file_count} bytes={info.total_size}"
                )
            return 0

        if args.command == "list":
            versions = repo.list_versions()
            if args.json:
                _print_json([_version_json(v) for v in versions])
            else:
                if not versions:
                    print("(no versions)")
                for v in versions:
                    named = f" name={v.name}" if v.name else ""
                    print(
                        f"{v.version_id}{named} "
                        f"files={v.file_count} bytes={v.total_size} "
                        f"created_at={v.created_at:.3f}"
                    )
            return 0

        if args.command == "show":
            files = repo.list_files(args.version)
            if args.json:
                _print_json([asdict(f) for f in files])
            else:
                for f in files:
                    print(f"{f.size:>12d}  {f.hash}  {f.path}")
            return 0

        if args.command == "delete":
            repo.delete(args.version)
            print(f"deleted {args.version}")
            return 0

        if args.command == "verify":
            report = repo.verify(args.version)
            if args.json:
                _print_json(_report_json(report))
            else:
                print(_human_verify(report))
            return 0 if report.ok else 1

        if args.command == "restore":
            report = repo.restore(args.version, args.target)
            if args.json:
                _print_json(_report_json(report))
            else:
                print(_human_restore(report))
            return 0 if report.ok else 1

        if args.command == "gc":
            report = repo.gc()
            if args.json:
                _print_json(_report_json(report))
            else:
                print(_human_gc(report))
            return 0

        if args.command in ("rebuild", "compact"):
            compact = not getattr(args, "index_only", False)
            generation = repo.rebuild_index(compact=compact)
            if args.json:
                _print_json({"generation": generation, "compacted": compact})
            else:
                if compact:
                    print(
                        f"compacted repository and rebuilt index, "
                        f"current generation={generation}"
                    )
                else:
                    print(f"rebuilt index, current generation={generation}")
            return 0

    finally:
        repo.close()
    return 2  # pragma: no cover


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
