"""Top-level `runr` CLI router and local maintenance commands."""

import argparse
import os
import shutil
import subprocess
import sys
from pathlib import Path

from runr import __version__, config, github, invite, ssh, worker
from runr.permanent import install as permanent_install


def doctor_main(argv):
    argparse.ArgumentParser(
        prog="runr doctor",
        description="Check local controller prerequisites without making changes.",
    ).parse_args(argv)
    py = f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}"
    py_ok = sys.version_info >= (3, 12)
    print(f"python3: {'ok' if py_ok else 'too old'} ({py}, need >= 3.12)")
    checks = [
        ("gh", "required for GitHub API"),
        ("ssh", "required for SSH workers"),
        ("tailscale", "needed for permanent and invite modes"),
        ("openssl", "needed for Tailscale invite mode"),
        ("colab", "optional, needed for Google Colab"),
        ("docker", "optional on controller"),
    ]
    for tool, note in checks:
        found = shutil.which(tool)
        status = f"ok ({found})" if found else f"missing ({note})"
        print(f"{tool}: {status}")
    cfg = config.config_path()
    print(
        f"config: {cfg} ({'present' if cfg.is_file() else 'not set, using defaults'})"
    )


def uninstall_main(argv):
    argparse.ArgumentParser(
        prog="runr uninstall",
        description="Remove curl-installed runr binaries while keeping configuration.",
    ).parse_args(argv)
    home = Path.home()
    bin_dir = home / ".local/bin"
    base = home / ".local/lib/runr"
    expected = {
        "runr": base / "current/runr",
        "runr-colab": base / "current/colab/colab-runner",
    }
    removed = False
    for name, target in expected.items():
        link = bin_dir / name
        if link.is_symlink() and link.readlink() == target:
            link.unlink()
            removed = True
    if base.exists() and not base.is_symlink():
        shutil.rmtree(base)
        removed = True
    if removed:
        print("Removed runr from ~/.local/bin and ~/.local/lib/runr.")
        print(
            "Configuration in ~/.config/runr and permanent data in ~/.local/share/runr were kept."
        )
    else:
        print("No curl installation of runr found in ~/.local/lib/runr.")


def main(argv):
    if not argv or argv[0] in ("-h", "--help"):
        print("""Run one GitHub Actions job on a Linux worker.

  runr workflow OWNER/REPO                 Print a test workflow
  runr setup TARGET [--pool OWNER/REPO]    Preview SSH setup. Add --apply to install.
  runr remote OWNER/REPO TARGET [--setup]  Run one queued job. Add --setup for a fresh host.
  runr permanent --host NAME --repo OWNER/REPO
                                           Preview, install, upgrade or retire an always-on server
  runr offer OWNER/REPO --output FILE      Invite a worker over Tailscale
  runr probe                               Check this worker's resources
  runr join --file FILE                    Accept a private invitation
  runr status OWNER/REPO                   List runners and matching queued jobs
  runr cleanup OWNER/REPO [--apply]        Remove offline runr/ci runner registrations
  runr doctor                              Check local controller prerequisites
  runr uninstall                           Remove curl-installed runr binaries
  runr --version                           Show version

For temporary jobs, use OWNER/REPO or a pool name from pools.json.
Run runr COMMAND --help for options.""")
        return
    action, *args = argv
    if action in ("-V", "--version"):
        print(f"runr {__version__}")
        return
    if action == "permanent":
        permanent_install.main(args)
        return
    if action in ("probe", "join"):
        worker.main(argv)
        return

    commands = {
        "workflow": config.workflow_main,
        "setup": ssh.setup_main,
        "remote": ssh.main,
        "offer": invite.main,
        "status": github.status_main,
        "cleanup": github.cleanup_main,
        "doctor": doctor_main,
        "uninstall": uninstall_main,
    }
    if action not in commands:
        sys.exit("Unknown command. Run runr --help")
    commands[action](args)


def main_entry(argv=None):
    os.umask(0o077)
    sys.dont_write_bytecode = True
    args = sys.argv[1:] if argv is None else argv
    try:
        main(args)
    except (ValueError, FileNotFoundError, FileExistsError, TimeoutError) as error:
        sys.exit(str(error))
    except (KeyError, TypeError, OSError, subprocess.SubprocessError) as error:
        cmd = args[0] if args else "runr"
        sys.exit(
            f"runr stopped during {cmd} ({type(error).__name__}). Check the target, configuration and access."
        )
