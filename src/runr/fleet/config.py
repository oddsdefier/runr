"""Fleet configuration loading and strict boundary validation."""

from __future__ import annotations

import json
import math
import os
import re
from dataclasses import asdict, fields
from pathlib import Path
from typing import Any

from runr import config as pool_config
from runr import ssh, worker
from runr.fleet.models import (
    Capabilities,
    FleetConfig,
    FleetDefaults,
    GitHubAppConfig,
    IdleStopPolicy,
    MemberMode,
    MemberSpec,
    PermanentError,
    ProviderConfig,
    StorageConfig,
)

SUPPORTED_VERSION = 1
MAX_FLEET_CONFIG_BYTES = 262144
PROVIDER_MODES: dict[str, MemberMode] = {
    "boat": MemberMode.ORCHESTRATED,
    "ssh": MemberMode.ORCHESTRATED,
    "boat-native": MemberMode.NATIVE,
    "github": MemberMode.NATIVE,
}
FORBIDDEN_SECRET_KEYS = frozenset(
    {
        "api_key",
        "apikey",
        "dsn",
        "token",
        "access_token",
        "password",
        "secret",
        "private_key",
        "jit",
        "jit_config",
    }
)
MEMBER_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9_.-]{0,39}$")
ENV_VAR_RE = re.compile(r"^[A-Z_][A-Z0-9_]{0,63}$")
BOAT_SANDBOX_RE = re.compile(r"^bx_[a-zA-Z0-9_-]{4,64}$")
ALLOWED_TOP_KEYS = frozenset(
    {"version", "defaults", "providers", "members", "github_app", "storage"}
)
ALLOWED_DEFAULT_KEYS = {field.name for field in fields(FleetDefaults)}
ALLOWED_PROVIDER_KEYS: dict[str, frozenset[str]] = {
    "boat": frozenset(
        {
            "enabled",
            "max_concurrency",
            "max_daily_usd",
            "ttl_seconds",
            "ssh_pubkey_path",
            "ssh_identity_path",
            "org",
            "fail_fast",
        }
    ),
    "ssh": frozenset({"enabled", "max_concurrency", "max_daily_usd"}),
    "boat-native": frozenset({"enabled", "stale_queue_seconds"}),
    "github": frozenset({"enabled", "stale_queue_seconds"}),
}
ALLOWED_COMMON_MEMBER_KEYS = frozenset(
    {
        "name",
        "provider",
        "mode",
        "enabled",
        "pools",
        "repos",
        "labels",
        "priority",
        "max_concurrency",
        "hourly_usd",
        "scale_min_queue",
        "idle_stop_policy",
        "ttl_seconds",
        "max_job_seconds",
        "capabilities",
    }
)
ALLOWED_PROVIDER_MEMBER_KEYS: dict[str, frozenset[str]] = {
    "boat": frozenset(
        {
            "sandbox_id",
            "ssh_pubkey_path",
            "ssh_identity_path",
            "org",
            "fail_fast",
            "snapshot_warn_days",
            "require_firewall",
            "work_dir",
        }
    ),
    "ssh": frozenset(
        {
            "target",
            "config_file",
            "status_cmd",
            "start_cmd",
            "stop_cmd",
            "require_firewall",
            "work_dir",
        }
    ),
    "boat-native": frozenset({"stale_queue_seconds"}),
    "github": frozenset({"stale_queue_seconds"}),
}


def fleet_config_path() -> Path:
    if "RUNR_FLEET_CONFIG" in os.environ:
        return Path(os.environ["RUNR_FLEET_CONFIG"])
    return Path.home() / ".config/runr/fleet.json"


def _reject_secret_keys(obj: Any, where: str) -> None:
    if isinstance(obj, dict):
        for key, value in obj.items():
            if str(key).lower() in FORBIDDEN_SECRET_KEYS:
                raise PermanentError(
                    f"Refusing raw credential field {key!r} in {where}; "
                    "use environment variables or CLI auth stores instead"
                )
            _reject_secret_keys(value, f"{where}.{key}")
    elif isinstance(obj, list):
        for idx, item in enumerate(obj):
            _reject_secret_keys(item, f"{where}[{idx}]")


def _positive_int(value: Any, name: str, *, minimum: int = 1) -> int:
    if type(value) is not int or value < minimum:
        raise PermanentError(f"{name} must be an integer >= {minimum}")
    return value


def _non_negative_float(value: Any, name: str) -> float:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value < 0
    ):
        raise PermanentError(f"{name} must be a non-negative number")
    return float(value)


def _policy(value: Any, name: str) -> IdleStopPolicy:
    try:
        return IdleStopPolicy(value)
    except ValueError:
        allowed = ", ".join(p.value for p in IdleStopPolicy)
        raise PermanentError(f"{name} must be one of: {allowed}") from None


def _string_list(value: Any, name: str, *, allow_empty: bool = True) -> tuple[str, ...]:
    if not isinstance(value, list) or (not allow_empty and not value):
        raise PermanentError(
            f"{name} must be a {'non-empty ' if not allow_empty else ''}list of strings"
        )
    out = []
    for item in value:
        if not isinstance(item, str) or not item.strip() or "\x00" in item:
            raise PermanentError(f"{name} entries must be non-empty strings")
        out.append(item)
    return tuple(out)


def _parse_defaults(raw: Any) -> FleetDefaults:
    if raw is None:
        return FleetDefaults()
    if not isinstance(raw, dict):
        raise PermanentError("fleet.json 'defaults' must be an object")
    unknown = raw.keys() - ALLOWED_DEFAULT_KEYS
    if unknown:
        raise PermanentError(f"Unknown defaults fields: {', '.join(sorted(unknown))}")
    values = {}
    for key, value in raw.items():
        name = f"defaults.{key}"
        if key == "idle_stop_policy":
            values[key] = _policy(value, name)
        elif key in {"max_daily_usd", "max_run_usd"}:
            values[key] = _non_negative_float(value, name)
        elif key == "max_poll_interval_seconds":
            values[key] = (
                None if value is None else _positive_int(value, name, minimum=1)
            )
        else:
            values[key] = _positive_int(
                value, name, minimum=10 if key == "pickup_timeout_seconds" else 1
            )
    parsed = FleetDefaults(**values)
    if (
        parsed.max_poll_interval_seconds is not None
        and parsed.max_poll_interval_seconds < parsed.poll_interval_seconds
    ):
        raise PermanentError(
            "defaults.max_poll_interval_seconds must be >= defaults.poll_interval_seconds"
        )
    return parsed


def _parse_providers(raw: Any) -> dict[str, ProviderConfig]:
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        raise PermanentError("fleet.json 'providers' must be an object")
    parsed: dict[str, ProviderConfig] = {}
    for name, body in raw.items():
        if name not in PROVIDER_MODES:
            raise PermanentError(
                f"Unknown provider {name!r}. Supported: {', '.join(sorted(PROVIDER_MODES))}"
            )
        if not isinstance(body, dict):
            raise PermanentError(f"providers.{name} must be an object")
        unknown = body.keys() - ALLOWED_PROVIDER_KEYS[name]
        if unknown:
            raise PermanentError(
                f"Unknown fields in providers.{name}: {', '.join(sorted(unknown))}"
            )
        enabled = body.get("enabled", True)
        if type(enabled) is not bool:
            raise PermanentError(f"providers.{name}.enabled must be boolean")
        max_conc = (
            _positive_int(body["max_concurrency"], f"providers.{name}.max_concurrency")
            if "max_concurrency" in body
            else 2
        )
        max_daily = (
            _non_negative_float(
                body["max_daily_usd"], f"providers.{name}.max_daily_usd"
            )
            if "max_daily_usd" in body and body["max_daily_usd"] is not None
            else None
        )
        if "ttl_seconds" in body:
            _positive_int(body["ttl_seconds"], "provider ttl_seconds", minimum=60)
        if "stale_queue_seconds" in body:
            _positive_int(body["stale_queue_seconds"], "provider stale_queue_seconds")
        for key in ("org", "ssh_identity_path", "ssh_pubkey_path"):
            if key in body and (
                not isinstance(body[key], str) or not body[key].strip()
            ):
                raise PermanentError(f"Invalid provider {key}")
        if "fail_fast" in body and type(body["fail_fast"]) is not bool:
            raise PermanentError("fail_fast must be boolean")
        settings = {
            k: v
            for k, v in body.items()
            if k not in ("enabled", "max_concurrency", "max_daily_usd")
        }
        parsed[name] = ProviderConfig(
            name=name,
            enabled=enabled,
            max_concurrency=max_conc,
            max_daily_usd=max_daily,
            settings=settings,
        )
    return parsed


def _parse_capabilities(raw: Any, member_name: str) -> Capabilities:
    if raw is None:
        return Capabilities()
    if not isinstance(raw, dict):
        raise PermanentError(f"member {member_name!r} capabilities must be an object")
    allowed = {"arch", "gpu", "docker", "cpu", "ram_gib", "disk_gib"}
    unknown = raw.keys() - allowed
    if unknown:
        raise PermanentError(
            f"Unknown capability fields on {member_name!r}: {', '.join(sorted(unknown))}"
        )
    arch = raw.get("arch", "x64")
    if arch not in ("x64", "arm64"):
        raise PermanentError(f"member {member_name!r} arch must be 'x64' or 'arm64'")
    gpu = raw.get("gpu", False)
    docker = raw.get("docker", True)
    if type(gpu) is not bool or type(docker) is not bool:
        raise PermanentError(f"member {member_name!r} gpu and docker must be booleans")
    return Capabilities(
        arch=arch,
        gpu=gpu,
        docker=docker,
        cpu=(
            _positive_int(raw["cpu"], f"{member_name}.capabilities.cpu")
            if "cpu" in raw
            else None
        ),
        ram_gib=(
            _positive_int(raw["ram_gib"], f"{member_name}.capabilities.ram_gib")
            if "ram_gib" in raw
            else None
        ),
        disk_gib=(
            _positive_int(raw["disk_gib"], f"{member_name}.capabilities.disk_gib")
            if "disk_gib" in raw
            else None
        ),
    )


def _parse_member(
    raw: Any, defaults: FleetDefaults, providers: dict[str, ProviderConfig]
) -> MemberSpec:
    if not isinstance(raw, dict):
        raise PermanentError("Each entry in 'members' must be an object")
    name = raw.get("name")
    if not isinstance(name, str) or not MEMBER_NAME_RE.fullmatch(name):
        raise PermanentError(
            f"Invalid member name {name!r}: use 1-40 lowercase letters, digits, ., _, or -"
        )
    provider = raw.get("provider")
    if provider not in PROVIDER_MODES:
        raise PermanentError(
            f"Member {name!r} has unknown provider {provider!r}. "
            f"Supported: {', '.join(sorted(PROVIDER_MODES))}"
        )
    expected_mode = PROVIDER_MODES[provider]
    mode_raw = raw.get("mode", expected_mode.value)
    try:
        mode = MemberMode(mode_raw)
    except ValueError:
        raise PermanentError(
            f"Member {name!r} mode must be 'orchestrated' or 'native'"
        ) from None
    if mode != expected_mode:
        raise PermanentError(
            f"Member {name!r}: provider {provider!r} only supports mode {expected_mode.value!r}"
        )

    allowed = ALLOWED_COMMON_MEMBER_KEYS | ALLOWED_PROVIDER_MEMBER_KEYS[provider]
    unknown = raw.keys() - allowed
    if unknown:
        raise PermanentError(
            f"Unknown fields in member {name!r}: {', '.join(sorted(unknown))}"
        )

    enabled = raw.get("enabled", True)
    if type(enabled) is not bool:
        raise PermanentError(f"member {name!r} enabled must be boolean")

    pools = _string_list(raw.get("pools", []), f"member {name!r} pools")
    repos = _string_list(raw.get("repos", []), f"member {name!r} repos")
    labels = _string_list(raw.get("labels", []), f"member {name!r} labels")
    for repo in repos:
        worker.validate_repo(repo)
    if mode == MemberMode.ORCHESTRATED and not pools:
        raise PermanentError(
            f"Orchestrated member {name!r} must declare at least one entry in 'pools' (or ['*'])"
        )
    if mode == MemberMode.NATIVE and not repos:
        raise PermanentError(
            f"Native member {name!r} must declare at least one OWNER/REPO in 'repos'"
        )

    priority = (
        _positive_int(raw["priority"], f"member {name!r} priority", minimum=0)
        if "priority" in raw
        else 100
    )
    max_concurrency = (
        _positive_int(raw["max_concurrency"], f"member {name!r} max_concurrency")
        if "max_concurrency" in raw
        else 1
    )
    if max_concurrency != 1:
        raise PermanentError(
            "Each dedicated worker supports one job. Set concurrency on the provider."
        )
    hourly_usd = (
        _non_negative_float(raw["hourly_usd"], f"member {name!r} hourly_usd")
        if "hourly_usd" in raw
        else (0.036 if provider == "boat" else 0.0)
    )
    scale_min_queue = (
        _positive_int(raw["scale_min_queue"], f"member {name!r} scale_min_queue")
        if "scale_min_queue" in raw
        else 1
    )
    default_policy = (
        IdleStopPolicy.NEVER
        if provider == "ssh" and "stop_cmd" not in raw
        else defaults.idle_stop_policy
    )
    idle_stop_policy = (
        _policy(raw["idle_stop_policy"], f"member {name!r} idle_stop_policy")
        if "idle_stop_policy" in raw
        else default_policy
    )
    prov_ttl = providers.get(provider, ProviderConfig(provider)).settings.get(
        "ttl_seconds", 3600
    )
    ttl_seconds = (
        _positive_int(raw["ttl_seconds"], f"member {name!r} ttl_seconds", minimum=60)
        if "ttl_seconds" in raw
        else int(prov_ttl)
    )
    max_job_seconds = (
        _positive_int(
            raw["max_job_seconds"], f"member {name!r} max_job_seconds", minimum=30
        )
        if "max_job_seconds" in raw
        else None
    )

    settings: dict[str, Any] = {}
    if provider == "boat":
        sandbox_id = raw.get("sandbox_id")
        if not isinstance(sandbox_id, str) or not BOAT_SANDBOX_RE.fullmatch(sandbox_id):
            raise PermanentError(
                f"Member {name!r} requires an existing Boat sandbox_id"
            )
        settings["sandbox_id"] = sandbox_id
        for opt in ("ssh_pubkey_path", "ssh_identity_path", "org"):
            if opt in raw:
                if not isinstance(raw[opt], str) or not raw[opt].strip():
                    raise PermanentError(f"Member {name!r} {opt} must be a string")
                settings[opt] = raw[opt]
        if "fail_fast" in raw:
            if type(raw["fail_fast"]) is not bool:
                raise PermanentError(f"Member {name!r} fail_fast must be boolean")
            settings["fail_fast"] = raw["fail_fast"]
        if "snapshot_warn_days" in raw:
            settings["snapshot_warn_days"] = _positive_int(
                raw["snapshot_warn_days"], f"member {name!r} snapshot_warn_days"
            )
        if "require_firewall" in raw:
            if type(raw["require_firewall"]) is not bool:
                raise PermanentError(
                    f"Member {name!r} require_firewall must be boolean"
                )
            settings["require_firewall"] = raw["require_firewall"]
        if "work_dir" in raw:
            try:
                settings["work_dir"] = worker.validate_work_dir(raw["work_dir"])
            except ValueError as err:
                raise PermanentError(f"Member {name!r} work_dir: {err}") from None
    elif provider == "ssh":
        target = raw.get("target")
        if not isinstance(target, str):
            raise PermanentError(f"SSH member {name!r} requires 'target'")
        try:
            ssh.validate_target(target)
        except ValueError as err:
            raise PermanentError(f"SSH member {name!r}: {err}") from None
        settings["target"] = target
        if "config_file" in raw:
            if (
                not isinstance(raw["config_file"], str)
                or not raw["config_file"].strip()
            ):
                raise PermanentError(f"SSH member {name!r} config_file must be a path")
            settings["config_file"] = raw["config_file"]
        for hook in ("status_cmd", "start_cmd", "stop_cmd"):
            if hook in raw:
                settings[hook] = list(
                    _string_list(
                        raw[hook], f"member {name!r} {hook}", allow_empty=False
                    )
                )
        if "require_firewall" in raw:
            if type(raw["require_firewall"]) is not bool:
                raise PermanentError(
                    f"Member {name!r} require_firewall must be boolean"
                )
            settings["require_firewall"] = raw["require_firewall"]
        if "work_dir" in raw:
            try:
                settings["work_dir"] = worker.validate_work_dir(raw["work_dir"])
            except ValueError as err:
                raise PermanentError(f"Member {name!r} work_dir: {err}") from None
    else:
        if "stale_queue_seconds" in raw:
            settings["stale_queue_seconds"] = _positive_int(
                raw["stale_queue_seconds"], f"member {name!r} stale_queue_seconds"
            )
        if not labels:
            labels = ("boat",) if provider == "boat-native" else ("ubuntu-latest",)

    caps = _parse_capabilities(raw.get("capabilities"), name)
    return MemberSpec(
        name=name,
        provider=provider,
        mode=mode,
        enabled=enabled,
        pools=pools,
        repos=repos,
        labels=labels,
        priority=priority,
        max_concurrency=max_concurrency,
        hourly_usd=hourly_usd,
        scale_min_queue=scale_min_queue,
        idle_stop_policy=idle_stop_policy,
        ttl_seconds=ttl_seconds,
        max_job_seconds=max_job_seconds,
        capabilities=caps,
        settings=settings,
    )


def _parse_github_app(raw: Any) -> GitHubAppConfig | None:
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise PermanentError("fleet.json 'github_app' must be an object")
    allowed = {"app_id", "installation_id", "private_key_path", "api_url"}
    unknown = raw.keys() - allowed
    if unknown:
        raise PermanentError(f"Unknown github_app fields: {', '.join(sorted(unknown))}")
    app_id = str(raw.get("app_id", "")).strip()
    inst_id = str(raw.get("installation_id", "")).strip()
    key_path = raw.get("private_key_path")
    api_url = str(raw.get("api_url") or "https://api.github.com").strip()
    if not app_id.isdigit() or not inst_id.isdigit():
        raise PermanentError(
            "github_app.app_id and github_app.installation_id must be numeric IDs"
        )
    if not isinstance(key_path, str) or not key_path.strip() or "\x00" in key_path:
        raise PermanentError("github_app.private_key_path must be a non-empty path")
    if not api_url.startswith("https://"):
        raise PermanentError("github_app.api_url must use HTTPS")
    return GitHubAppConfig(
        app_id=app_id,
        installation_id=inst_id,
        private_key_path=key_path,
        api_url=api_url,
    )


def _parse_storage(raw: Any) -> StorageConfig:
    if raw is None:
        return StorageConfig()
    if not isinstance(raw, dict):
        raise PermanentError("fleet.json 'storage' must be an object")
    allowed = {"backend", "dsn_env", "leader_ttl_seconds"}
    unknown = raw.keys() - allowed
    if unknown:
        raise PermanentError(f"Unknown storage fields: {', '.join(sorted(unknown))}")
    backend = str(raw.get("backend") or "sqlite").strip().lower()
    if backend not in ("sqlite", "postgres"):
        raise PermanentError("storage.backend must be 'sqlite' or 'postgres'")
    dsn_env = str(raw.get("dsn_env") or "RUNR_FLEET_DSN").strip()
    if not ENV_VAR_RE.fullmatch(dsn_env):
        raise PermanentError(
            f"storage.dsn_env must be an uppercase environment variable name, got {dsn_env!r}"
        )
    ttl = (
        _positive_int(
            raw["leader_ttl_seconds"], "storage.leader_ttl_seconds", minimum=5
        )
        if "leader_ttl_seconds" in raw
        else 60
    )
    return StorageConfig(backend=backend, dsn_env=dsn_env, leader_ttl_seconds=ttl)


def load_fleet(path: Path | None = None) -> FleetConfig:
    target = fleet_config_path() if path is None else Path(path)
    if not target.is_file():
        raise FileNotFoundError(
            f"Fleet configuration not found at {target}. Run 'runr fleet init --apply' or set RUNR_FLEET_CONFIG."
        )
    try:
        raw_text = pool_config._read_regular_file(
            target,
            max_bytes=MAX_FLEET_CONFIG_BYTES,
            nofollow=True,
            require_non_empty=True,
            label="Fleet configuration",
        )
        data = json.loads(raw_text)
    except (ValueError, json.JSONDecodeError) as err:
        raise PermanentError(f"Invalid fleet configuration {target}: {err}") from None

    if not isinstance(data, dict):
        raise PermanentError("Fleet configuration root must be a JSON object")
    _reject_secret_keys(data, str(target))

    unknown = data.keys() - ALLOWED_TOP_KEYS
    if unknown:
        raise PermanentError(
            f"Unknown top-level fields in {target}: {', '.join(sorted(unknown))}"
        )
    if data.get("version") != SUPPORTED_VERSION:
        raise PermanentError(
            f"Unsupported fleet.json version {data.get('version')!r}; expected {SUPPORTED_VERSION}"
        )
    defaults = _parse_defaults(data.get("defaults"))
    providers = _parse_providers(data.get("providers"))
    github_app = _parse_github_app(data.get("github_app"))
    storage = _parse_storage(data.get("storage"))
    raw_members = data.get("members")
    if not isinstance(raw_members, list) or not raw_members:
        raise PermanentError("fleet.json 'members' must be a non-empty list")

    members: list[MemberSpec] = []
    seen_names: set[str] = set()
    for item in raw_members:
        spec = _parse_member(item, defaults, providers)
        if spec.name in seen_names:
            raise PermanentError(f"Duplicate fleet member name: {spec.name!r}")
        if spec.target and any(m.target == spec.target for m in members):
            raise PermanentError(f"Duplicate fleet target: {spec.target}")
        seen_names.add(spec.name)
        members.append(spec)

    return FleetConfig(
        version=SUPPORTED_VERSION,
        path=target,
        defaults=defaults,
        providers=providers,
        members=tuple(members),
        github_app=github_app,
        storage=storage,
    )


def audit_security_posture(fleet: FleetConfig) -> list[dict[str, str]]:
    """Return security posture warnings for a fleet configuration."""
    findings: list[dict[str, str]] = []
    if fleet.github_app is None:
        findings.append(
            {
                "severity": "info",
                "code": "long_lived_github_auth",
                "detail": "Configure github_app for short-lived installation tokens instead of long-lived CLI credentials.",
            }
        )
    for member in fleet.members:
        if not member.enabled or member.mode != MemberMode.ORCHESTRATED:
            continue
        repos = {p.lower() for p in member.pools if "/" in p}
        if "*" in member.pools or len(repos) > 1:
            findings.append(
                {
                    "severity": "warn",
                    "code": "shared_docker_kernel",
                    "member": member.name,
                    "detail": (
                        f"Member {member.name!r} shares one Docker host kernel across multiple pools/repositories; "
                        "use dedicated workers or disposable VMs per trust boundary."
                    ),
                }
            )
        if member.settings.get("require_firewall", True) is False:
            findings.append(
                {
                    "severity": "warn",
                    "code": "firewall_check_disabled",
                    "member": member.name,
                    "detail": f"Member {member.name!r} disables pre-dispatch ci_guard firewall verification.",
                }
            )
    return findings


def default_fleet_template(
    *,
    repo: str = "alex/widget",
    boat_sandbox_id: str | None = None,
    ssh_target: str | None = None,
) -> dict[str, Any]:
    worker.validate_repo(repo)
    members: list[dict[str, Any]] = []
    if ssh_target:
        ssh.validate_target(ssh_target)
        members.append(
            {
                "name": "ssh-primary",
                "provider": "ssh",
                "mode": "orchestrated",
                "target": ssh_target,
                "pools": [repo],
                "priority": 10,
                "max_concurrency": 1,
                "hourly_usd": 0.0,
                "idle_stop_policy": "never",
                "capabilities": {"arch": "x64", "gpu": False, "docker": True},
            }
        )
    boat_member: dict[str, Any] = {
        "name": "boat-primary",
        "provider": "boat",
        "mode": "orchestrated",
        "pools": [repo],
        "priority": 20,
        "max_concurrency": 1,
        "hourly_usd": 0.036,
        "ttl_seconds": 3600,
        "max_job_seconds": 1800,
        "idle_stop_policy": "if_started",
        "capabilities": {"arch": "x64", "gpu": False, "docker": True},
    }
    if boat_sandbox_id:
        if not BOAT_SANDBOX_RE.fullmatch(boat_sandbox_id):
            raise PermanentError(f"Invalid Boat sandbox ID: {boat_sandbox_id!r}")
        boat_member["sandbox_id"] = boat_sandbox_id
        members.append(boat_member)
    if boat_sandbox_id or not ssh_target:
        members.append(
            {
                "name": "boat-ci",
                "provider": "boat-native",
                "mode": "native",
                "repos": [repo],
                "labels": ["boat"],
            }
        )
    members.append(
        {
            "name": "github-hosted",
            "provider": "github",
            "mode": "native",
            "repos": [repo],
            "labels": ["ubuntu-latest"],
        }
    )
    defaults_dict = asdict(FleetDefaults())
    defaults_dict["max_poll_interval_seconds"] = 60
    return {
        "version": SUPPORTED_VERSION,
        "defaults": defaults_dict,
        "providers": {
            "boat": {
                "max_concurrency": 2,
                "max_daily_usd": 3.0,
                "ttl_seconds": 3600,
                "ssh_pubkey_path": "~/.ssh/id_ed25519.pub",
                "ssh_identity_path": "~/.ssh/id_ed25519",
            },
            "ssh": {"max_concurrency": 4},
            "boat-native": {"enabled": True},
            "github": {"enabled": True},
        },
        "members": members,
    }
