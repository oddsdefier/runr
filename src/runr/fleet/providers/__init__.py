"""Provider registry for runr fleet."""

from __future__ import annotations

from runr.fleet.models import FleetConfig, PermanentError
from runr.fleet.provider import ManagedHost
from runr.fleet.providers.boat import BoatProvider
from runr.fleet.providers.github_hosted import GitHubHostedProvider
from runr.fleet.providers.ssh import SshProvider

ProviderAdapter = ManagedHost | GitHubHostedProvider

PROVIDER_CLASSES: dict[str, type[ProviderAdapter]] = {
    "boat": BoatProvider,
    "boat-native": GitHubHostedProvider,
    "ssh": SshProvider,
    "github": GitHubHostedProvider,
}


def build_providers(fleet: FleetConfig) -> dict[str, ProviderAdapter]:
    instances: dict[str, ProviderAdapter] = {}
    needed = {member.provider for member in fleet.members} | set(fleet.providers.keys())
    for name in sorted(needed):
        cls = PROVIDER_CLASSES.get(name)
        if cls is None:
            raise PermanentError(f"Unsupported provider: {name!r}")
        instances[name] = cls(config=fleet.provider_config(name))
    return instances


__all__ = [
    "BoatProvider",
    "GitHubHostedProvider",
    "PROVIDER_CLASSES",
    "ProviderAdapter",
    "SshProvider",
    "build_providers",
]
