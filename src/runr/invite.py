"""Tailscale one-time TLS invitation handoff."""

import argparse
import base64
import inspect
import ipaddress
import json
import os
import secrets
import socket
import ssl
import subprocess
import tempfile
import time
from pathlib import Path

from runr import config, github, lock, worker

MAX_FAILED_ATTEMPTS = 20


class Invite:
    def __init__(self, pool, expires):
        self.pool = pool
        self.secret = secrets.token_urlsafe(32)
        self.expires = expires
        self.used = False

    def claim(self, secret, caps, now):
        if (
            self.used
            or now >= self.expires
            or not secrets.compare_digest(self.secret, secret)
        ):
            raise ValueError("Expired, invalid or incompatible invitation")
        worker.validate(self.pool, caps)
        self.used = True


def offer(
    address, pool, publish, assign, ttl=600, *, delete_runner=github.delete_runner
):
    """Issue one invitation on a private interface and close the listener after acceptance."""
    if pool.get("image") == "custom":
        raise ValueError("Custom Dockerfiles are supported in SSH mode only")
    if address != "127.0.0.1" and ipaddress.ip_address(
        address
    ) not in ipaddress.ip_network("100.64.0.0/10"):
        raise ValueError("Expected a Tailscale address")
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    with tempfile.TemporaryDirectory() as d:
        pem = Path(d) / "cert.pem"
        key = Path(d) / "key.pem"
        subprocess.run(
            [
                "openssl",
                "req",
                "-x509",
                "-newkey",
                "ec",
                "-pkeyopt",
                "ec_paramgen_curve:prime256v1",
                "-nodes",
                "-days",
                "1",
                "-keyout",
                key,
                "-out",
                pem,
                "-subj",
                "/CN=runner",
                "-addext",
                f"subjectAltName=IP:{address}",
            ],
            check=True,
            stderr=subprocess.DEVNULL,
        )
        context.load_cert_chain(pem, key)
        cert = pem.read_text()
    assign_params = inspect.signature(assign).parameters
    accepts_registered = "on_registered" in assign_params or any(
        p.kind == inspect.Parameter.VAR_KEYWORD for p in assign_params.values()
    )
    with socket.socket() as server:
        server.bind((address, 0))
        server.listen(3)
        invite = Invite(pool, time.monotonic() + ttl)
        message = {
            "host": address,
            "port": server.getsockname()[1],
            "cert": cert,
            "secret": invite.secret,
            "pool": pool,
        }
        publish(base64.urlsafe_b64encode(json.dumps(message).encode()).decode())
        failed_attempts = 0
        while not invite.used:
            left = invite.expires - time.monotonic()
            if left <= 0:
                raise TimeoutError("Invitation expired")
            server.settimeout(left)
            conn, _ = server.accept()
            registered = []
            try:
                with conn:
                    conn.settimeout(8)
                    with context.wrap_socket(conn, server_side=True) as tls:
                        with tls.makefile("rb") as reader:
                            req = json.loads(reader.readline(4096))
                        if (
                            not isinstance(req, dict)
                            or not isinstance(req.get("secret"), str)
                            or not isinstance(req.get("caps"), dict)
                        ):
                            raise ValueError("Invalid invitation payload")
                        invite.claim(req["secret"], req["caps"], time.monotonic())
                        server.close()

                        def alive():
                            tls.sendall(b'{"ping":true}\n')
                            return tls.recv(1) == b"1"

                        if accepts_registered:
                            jit = assign(
                                pool,
                                alive=alive,
                                on_registered=registered.append,
                            )
                        else:
                            jit = assign(pool, alive=alive)
                        tls.sendall(json.dumps({"jit": jit}).encode() + b"\n")
            except BaseException as error:
                if registered:
                    delete_runner(pool["repo"], registered[0])
                if invite.used or not isinstance(
                    error, (ValueError, OSError, TypeError, KeyError)
                ):
                    raise
                failed_attempts += 1
                if failed_attempts >= MAX_FAILED_ATTEMPTS:
                    raise ValueError("Too many failed invitation attempts") from None


def main(argv):
    parser = argparse.ArgumentParser(prog="runr offer", allow_abbrev=False)
    path = config.config_path()
    parser.add_argument("pool", metavar="OWNER/REPO|POOL")
    parser.add_argument(
        "--output",
        type=Path,
        required=True,
        help="new private file outside the installer",
    )
    parser.add_argument(
        "--trusted-writer",
        action="append",
        default=[],
        help="allow reviewed GitHub writers on private repositories with forks disabled",
    )
    args = parser.parse_args(argv)
    pool = config.load_pool(
        path, args.pool, trusted_writers=args.trusted_writer or None
    )
    if args.output.resolve().is_relative_to(config.checkout_root()):
        parser.error("Keep invitation files outside the installer")
    with lock.pool_lock(pool), args.output.open("x") as out:
        os.fchmod(out.fileno(), 0o600)

        def publish(value):
            out.write(value + "\n")
            out.flush()
            print(f"Private handoff ready at {args.output}", flush=True)

        ip = subprocess.check_output(
            ["tailscale", "ip", "-4"], text=True, timeout=8
        ).strip()
        offer(ip, pool, publish, github.dispatch)
