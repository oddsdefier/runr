"""Check the trusted GitHub writers before each new registration."""

import json
import subprocess
import sys


def verify(repo, trusted, read):
    metadata = json.loads(read(["gh", "api", f"repos/{repo}"]))
    if (
        (metadata.get("full_name") or "").lower() != repo.lower()
        or metadata.get("private") is not True
        or metadata.get("allow_forking") is not False
        or metadata.get("forks_count") != 0
    ):
        raise ValueError(
            "Require a private repository with forks disabled and no existing forks"
        )
    writers = read(
        [
            "gh",
            "api",
            "--paginate",
            f"repos/{repo}/collaborators?per_page=100",
            "--jq",
            ".[] | select(.permissions.push or .permissions.admin) | .login",
        ]
    )
    allowed = {name.lower() for name in trusted}
    if not writers.strip() or any(
        login.lower() not in allowed for login in writers.splitlines()
    ):
        raise ValueError(
            "Review repository writers and the trusted writer list before registration"
        )


def owner_only(repo, read):
    owner = repo.split("/")[0].lower()
    meta = json.loads(read(["gh", "api", f"repos/{repo}"]))
    account = meta.get("owner", {})
    if (
        (meta.get("full_name") or "").lower() != repo.lower()
        or meta.get("private") is not True
        or meta.get("forks_count") != 0
        or account.get("type") != "User"
        or (account.get("login") or "").lower() != owner
        or read(["gh", "api", "user", "--jq", ".login"]).strip().lower() != owner
    ):
        raise ValueError(
            f"Require the personal owner and a private repository without forks: {repo}"
        )
    members = read(
        [
            "gh",
            "api",
            "--paginate",
            f"repos/{repo}/collaborators?per_page=100",
            "--jq",
            ".[].login",
        ]
    )
    if [m.lower() for m in members.splitlines()] != [owner]:
        raise ValueError(f"runr requires the owner as sole collaborator: {repo}")


if __name__ == "__main__":

    def read(args):
        return subprocess.check_output(args, text=True, timeout=18)

    if sys.argv[1] == "--owner-only":
        owner_only(sys.argv[2], read)
    else:
        verify(sys.argv[1], sys.argv[2:], read)
