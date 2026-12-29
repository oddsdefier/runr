"""Native GitHub-hosted runner visibility adapter."""

from __future__ import annotations

import datetime as dt
import fnmatch
import time
from collections.abc import Callable
from typing import Any

from runr import github
from runr.fleet.models import (
    MemberMode,
    MemberSpec,
    NativeReport,
    ProviderConfig,
    redact,
)
from runr.fleet.provider import NativeProvider


def _iso_age_seconds(value: Any, now: float) -> float | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        ts = dt.datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
        return max(0.0, now - ts)
    except ValueError:
        return None


def _matches_any_label(job_labels: list[str], patterns: tuple[str, ...]) -> bool:
    wanted = [p.lower() for p in (patterns or ("ubuntu-*",))]
    for label in job_labels:
        low = label.lower()
        if any(fnmatch.fnmatchcase(low, pat) for pat in wanted):
            return True
    return False


class GitHubHostedProvider(NativeProvider):
    """Observes GitHub-hosted runner queues (`ubuntu-latest`, etc.) without interfering."""

    name = "github"
    mode = MemberMode.NATIVE

    def __init__(
        self,
        config: ProviderConfig | None = None,
        *,
        read_gh: Callable[[str], Any] = github.pages,
        clock: Callable[[], float] = time.time,
    ) -> None:
        super().__init__(config)
        self._read_gh = read_gh
        self._clock = clock

    def inspect_native(self, member: MemberSpec, repos: list[str]) -> NativeReport:
        target_repos = tuple(repos or member.repos)
        stale_limit = int(
            member.settings.get(
                "stale_queue_seconds",
                self.config.settings.get("stale_queue_seconds", 600),
            )
        )
        now = self._clock()
        queued: list[dict[str, Any]] = []
        running: list[dict[str, Any]] = []
        warnings: list[str] = []

        for repo in target_repos:
            try:
                jobs = github.list_repo_jobs(repo, read=self._read_gh)
            except Exception as err:
                warnings.append(
                    f"GitHub API check failed for {repo}: {redact(str(err), max_len=160)}"
                )
                continue
            for job in jobs:
                if not _matches_any_label(job.get("labels", []), member.labels):
                    continue
                entry = {
                    "id": job["id"],
                    "run_id": job["run_id"],
                    "repo": repo,
                    "name": job["name"],
                    "status": job["status"],
                    "labels": job["labels"],
                    "created_at": job.get("created_at"),
                }
                if job["status"] == "queued":
                    age = _iso_age_seconds(job.get("created_at"), now)
                    if age is not None:
                        entry["queue_age_seconds"] = round(age, 1)
                        if age > stale_limit:
                            warnings.append(
                                f"{repo} job {job['id']} ({job['name']}) queued for {int(age)}s on {member.provider}"
                            )
                    queued.append(entry)
                elif job["status"] == "in_progress":
                    running.append(entry)

        return NativeReport(
            member=member.name,
            provider=member.provider,
            healthy=not warnings,
            repos=target_repos,
            queued_jobs=tuple(queued),
            running_jobs=tuple(running),
            warnings=tuple(warnings),
        )
