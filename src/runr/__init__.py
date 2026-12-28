"""Single-job GitHub Actions runners over SSH, Tailscale, permanent VPS, and Google Colab."""

from pathlib import Path

__version__ = "0.1.0"
PACKAGE_ROOT = Path(__file__).resolve().parent
ASSETS = PACKAGE_ROOT / "assets"
