"""Verify the deployed NATS broker is actually fail-closed: TLS + accounts + ACL.

This is a deployment probe, not a unit test. It talks to the real broker through
``dfc.runtime.transport.nats_backend`` so the client-side rules that production
uses (CA, verify flag, account/password pairing, token conflict) are the ones
being exercised.

Cases (all must pass, exit 0 only then):

1. correct CA + dfc-api credentials -> connected, JetStream reachable, and a
   publish/subscribe round trip on ``dfc.exec.>`` works;
2. wrong password -> connection refused;
3. no credentials -> connection refused;
4. correct credentials but no TLS -> connection refused (server requires TLS);
5. publish outside the account's ACL -> permissions violation.

Passwords are never printed; only the account name and the failure class.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import pathlib
import sys
import uuid

import nats
import nats.errors

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2]))

from dfc.runtime.transport import nats_backend  # noqa: E402

DEFAULT_ENV = r"C:\ProgramData\dfc\etc\dfc-api.env"
NATS_KEYS = (
    "DFC_NATS_URL",
    "DFC_NATS_TLS_CA",
    "DFC_NATS_TLS_VERIFY",
    "DFC_NATS_USER",
    "DFC_NATS_PASSWORD",
    "DFC_NATS_TOKEN",
)
FAILURES = 0


def _load_env(path: pathlib.Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for raw in path.read_text("utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        if key in NATS_KEYS:
            values[key] = value
    return values


def _apply(values: dict[str, str]) -> None:
    for key in NATS_KEYS:
        os.environ.pop(key, None)
    os.environ.update(values)


def _check(name: str, ok: bool, detail: str) -> None:
    global FAILURES
    print(f"{'PASS' if ok else 'FAIL'} {name}: {detail}")
    if not ok:
        FAILURES += 1


async def _connect(error_cb=None):
    options = nats_backend._connect_options()
    if error_cb is not None:
        options["error_cb"] = error_cb
    return await nats.connect(
        servers=nats_backend._servers(),
        connect_timeout=3,
        allow_reconnect=False,
        max_reconnect_attempts=0,
        **options,
    )


async def _expect_refused(name: str, label: str) -> None:
    try:
        nc = await _connect()
    except Exception as exc:  # noqa: BLE001 - probe, the class is the evidence
        _check(name, True, f"{label} -> refused ({type(exc).__name__})")
    else:
        await nc.close()
        _check(name, False, f"{label} -> connected, expected refusal")


async def _case_good() -> None:
    try:
        nc = await _connect()
    except Exception as exc:  # noqa: BLE001
        _check("case1-correct-creds", False, f"TLS+account refused: {type(exc).__name__}")
        return
    try:
        js = nc.jetstream()
        info = await js.account_info()
        subject = f"dfc.exec.verify.{uuid.uuid4().hex}"
        sub = await nc.subscribe(subject)
        await nc.publish(subject, b"ok")
        await nc.flush(timeout=3)
        msg = await sub.next_msg(timeout=3)
        _check(
            "case1-correct-creds",
            msg.data == b"ok",
            f"connected, jetstream streams={info.streams}, roundtrip on dfc.exec.> ok",
        )
    except Exception as exc:  # noqa: BLE001
        _check("case1-correct-creds", False, f"connected but probe failed: {type(exc).__name__}: {exc}")
    finally:
        await nc.close()


async def _case_acl() -> None:
    errors: list[Exception] = []
    async def collect(exc):
        errors.append(exc)

    try:
        nc = await _connect(error_cb=collect)
    except Exception as exc:  # noqa: BLE001
        _check("case5-acl", False, f"connect refused: {type(exc).__name__}")
        return
    try:
        await nc.publish("forbidden.subject.outside.dfc", b"x")
        await nc.flush(timeout=3)
    except Exception as exc:  # noqa: BLE001
        errors.append(exc)
    await asyncio.sleep(0.3)
    hit = [e for e in errors if "permission" in str(e).lower()]
    _check(
        "case5-acl",
        bool(hit),
        "publish outside dfc.exec.>/_INBOX was rejected" if hit else "no permissions violation received",
    )
    await nc.close()


async def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", default=DEFAULT_ENV, help="role env file holding the dfc-api NATS credentials")
    args = parser.parse_args()
    env_file = pathlib.Path(args.env_file)
    if not env_file.is_file():
        print(f"FAIL env: {env_file} not found", file=sys.stderr)
        return 2
    base = _load_env(env_file)
    if not base.get("DFC_NATS_USER") or not base.get("DFC_NATS_PASSWORD") or not base.get("DFC_NATS_TLS_CA"):
        print("FAIL env: DFC_NATS_USER/DFC_NATS_PASSWORD/DFC_NATS_TLS_CA missing", file=sys.stderr)
        return 2
    print(f"target {base.get('DFC_NATS_URL')} as {base['DFC_NATS_USER']} (password hidden)")

    _apply(base)
    await _case_good()

    wrong = dict(base)
    wrong["DFC_NATS_PASSWORD"] = base["DFC_NATS_PASSWORD"] + "-wrong"
    _apply(wrong)
    await _expect_refused("case2-wrong-password", "wrong password")

    anonymous = {k: v for k, v in base.items() if k not in ("DFC_NATS_USER", "DFC_NATS_PASSWORD", "DFC_NATS_TOKEN")}
    _apply(anonymous)
    await _expect_refused("case3-no-creds", "no credentials")

    plaintext = {k: v for k, v in base.items() if not k.startswith("DFC_NATS_TLS")}
    _apply(plaintext)
    await _expect_refused("case4-no-tls", "no TLS keys")

    _apply(base)
    await _case_acl()

    _apply({})
    print("ALL PASS" if FAILURES == 0 else f"{FAILURES} case(s) FAILED")
    return 0 if FAILURES == 0 else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
