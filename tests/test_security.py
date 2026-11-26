"""Encryption at rest, profile vault, and log redaction."""

import logging

import pytest
from cryptography.exceptions import InvalidTag

from reservoir.crypto import Cipher, KeyUnavailableError, _decode_key, generate_key, load_key
from reservoir.logging_setup import RedactingFilter, redact
from reservoir.vault import ProfileVault


def cipher():
    return Cipher(_decode_key(generate_key()))


def test_aes_gcm_roundtrip_and_aad_binding():
    c = cipher()
    blob = c.encrypt(b"cookie=abc", "reservoir:browser-profile:acct-01")
    assert b"cookie" not in blob
    assert c.decrypt(blob, "reservoir:browser-profile:acct-01") == b"cookie=abc"
    with pytest.raises(InvalidTag):
        c.decrypt(blob, "reservoir:browser-profile:acct-02")  # cannot swap sessions between accounts
    with pytest.raises(InvalidTag):
        cipher().decrypt(blob, "reservoir:browser-profile:acct-01")  # wrong key


def test_key_loading(tmp_path):
    k = generate_key()
    assert len(load_key(k)) == 32
    f = tmp_path / "key"
    f.write_text(k + "\n")
    assert load_key(master_key_file=str(f)) == load_key(k)
    with pytest.raises(KeyUnavailableError):
        load_key("dG9vc2hvcnQ=")


def test_vault_seal_open_roundtrip_drops_caches(tmp_path):
    v = ProfileVault(tmp_path / "sessions", tmp_path / "runtime", cipher())
    p = v._open_sync("acct-01")
    (p / "Default").mkdir()
    (p / "Default" / "Cookies").write_bytes(b"session-cookie-bytes")
    (p / "Default" / "Cache").mkdir()
    (p / "Default" / "Cache" / "big").write_bytes(b"x" * 10000)
    (p / "SingletonLock").write_text("lock")
    v._seal_sync("acct-01")
    assert not v.runtime_path("acct-01").exists()  # plaintext removed
    arc = v.archive_path("acct-01").read_bytes()
    assert b"session-cookie-bytes" not in arc
    p2 = v._open_sync("acct-01")
    assert (p2 / "Default" / "Cookies").read_bytes() == b"session-cookie-bytes"
    assert not (p2 / "Default" / "Cache").exists() and not (p2 / "SingletonLock").exists()


async def test_vault_seals_orphans_and_export_import(tmp_path):
    c = cipher()
    v = ProfileVault(tmp_path / "s", tmp_path / "r", c)
    (v.runtime_path("crashed")).mkdir(parents=True)
    (v.runtime_path("crashed") / "f").write_text("x")
    assert await v.seal_orphans(set()) == ["crashed"]
    blob = v.export_bytes("crashed")
    v2 = ProfileVault(tmp_path / "s2", tmp_path / "r2", c)
    v2.import_bytes("crashed", blob)
    with pytest.raises(InvalidTag):
        v2.import_bytes("other-label", blob)


@pytest.mark.parametrize(
    "raw",
    [
        "Authorization: Bearer abcdef123456789",
        '{"access_token": "abc.def.ghi-123456", "x": 1}',
        "refresh_token=RT-very-secret-value&client_id=1",
        "cookie: session=abc123456789",
        "token eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.dozjgNryP4J3jVmNHl0w5N_XgL0n3I9PlFUP0THsR8U",
    ],
)
def test_logs_never_contain_tokens(raw):
    out = redact(raw)
    for secret in ("abcdef123456789", "abc.def.ghi-123456", "RT-very-secret-value", "abc123456789", "eyJhbGci"):
        assert secret not in out


def test_redacting_filter_on_records(caplog):
    log = logging.getLogger("t")
    log.addFilter(RedactingFilter())
    with caplog.at_level(logging.INFO):
        log.info("got %s", "Bearer supersecrettoken1")
    assert "supersecrettoken1" not in caplog.text
