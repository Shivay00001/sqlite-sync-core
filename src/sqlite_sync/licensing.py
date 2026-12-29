"""
licensing.py - Offline dual-license verification for sqlite-sync-core.

Supports:
- Community tier (AGPL-3.0, default when no commercial key is supplied)
- Startup Commercial tier (proprietary embedding / closed-source SaaS)
- Enterprise / OEM tier (multi-node redistribution, RBAC, priority support)

License tokens are fully offline and self-contained (zero phone-home telemetry):
- v2 (recommended, asymmetric Ed25519 — ship only the public key in deployments):
    SSLC2.<base64url(canonical_json_payload)>.<base64url(ed25519_sig_64)>
- v1 (legacy symmetric HMAC-SHA256):
    SSLC.<base64url(canonical_json_payload)>.<base64url(hmac_sha256_sig)>
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import time
from dataclasses import dataclass
from enum import Enum
from typing import Any


class LicenseTier(str, Enum):
    COMMUNITY = "community"
    STARTUP = "startup"
    ENTERPRISE = "enterprise"


TIER_FEATURES: dict[LicenseTier, frozenset[str]] = {
    LicenseTier.COMMUNITY: frozenset({
        "core_sync",
        "bundles",
        "conflicts",
        "http_ws",
        "mcp_server",
        "rust_cdylib",
    }),
    LicenseTier.STARTUP: frozenset({
        "core_sync",
        "bundles",
        "conflicts",
        "http_ws",
        "mcp_server",
        "rust_cdylib",
        "proprietary_use",
        "saas_no_disclosure",
        "rbac_api_keys",
    }),
    LicenseTier.ENTERPRISE: frozenset({
        "core_sync",
        "bundles",
        "conflicts",
        "http_ws",
        "mcp_server",
        "rust_cdylib",
        "proprietary_use",
        "saas_no_disclosure",
        "rbac_api_keys",
        "oem_redistribution",
        "priority_sla",
        "audit_exports",
    }),
}


@dataclass(frozen=True)
class LicenseInfo:
    valid: bool
    tier: LicenseTier
    licensee: str
    license_id: str
    expires_at: int | None
    max_nodes: int | None
    features: frozenset[str]
    reason: str = "ok"

    def has_feature(self, feature: str) -> bool:
        return self.valid and feature in self.features

    @property
    def is_commercial(self) -> bool:
        return self.valid and self.tier in (LicenseTier.STARTUP, LicenseTier.ENTERPRISE)

    def check_node_limit(self, active_nodes: int) -> bool:
        """Return True if active_nodes is permitted under this license."""
        if not self.valid:
            return False
        if self.max_nodes is None:
            return True
        return active_nodes <= self.max_nodes

    def to_dict(self) -> dict[str, Any]:
        return {
            "valid": self.valid,
            "tier": self.tier.value,
            "commercial": self.is_commercial,
            "licensee": self.licensee,
            "license_id": self.license_id,
            "expires_at": self.expires_at,
            "max_nodes": self.max_nodes,
            "features": sorted(self.features),
            "reason": self.reason,
        }


def _b64u_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64u_decode(text: str) -> bytes:
    padding = (-len(text)) % 4
    return base64.urlsafe_b64decode((text + ("=" * padding)).encode("ascii"))


def community_license() -> LicenseInfo:
    """Default open-source AGPL-3.0 community license info."""
    return LicenseInfo(
        valid=True,
        tier=LicenseTier.COMMUNITY,
        licensee="AGPL-3.0 Community",
        license_id="agpl-3.0",
        expires_at=None,
        max_nodes=None,
        features=TIER_FEATURES[LicenseTier.COMMUNITY],
        reason="open_source_agpl3",
    )


def issue_license(
    licensee: str,
    tier: LicenseTier | str,
    signing_secret: bytes | str,
    license_id: str,
    expires_at: int | None = None,
    max_nodes: int | None = None,
    extra_features: list[str] | None = None,
) -> str:
    """Issue a signed offline commercial license token (`SSLC.<payload>.<sig>`)."""
    resolved_tier = LicenseTier(tier)
    secret_bytes = signing_secret.encode("utf-8") if isinstance(signing_secret, str) else signing_secret
    if not secret_bytes:
        raise ValueError("signing_secret must not be empty")

    payload: dict[str, Any] = {
        "id": license_id,
        "licensee": licensee,
        "tier": resolved_tier.value,
        "issued_at": int(time.time()),
        "expires_at": expires_at,
        "max_nodes": max_nodes,
    }
    if extra_features:
        payload["extra_features"] = sorted(set(extra_features))

    raw_payload = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    sig = hmac.new(secret_bytes, raw_payload, hashlib.sha256).digest()
    return f"SSLC.{_b64u_encode(raw_payload)}.{_b64u_encode(sig)}"


def issue_license_ed25519(
    licensee: str,
    tier: LicenseTier | str,
    ed25519_seed: bytes | str,
    license_id: str,
    expires_at: int | None = None,
    max_nodes: int | None = None,
    extra_features: list[str] | None = None,
) -> str:
    """Issue an asymmetric Ed25519 offline commercial license (`SSLC2.<payload>.<sig>`)."""
    from sqlite_sync import rust_backend

    resolved_tier = LicenseTier(tier)
    payload: dict[str, Any] = {
        "id": license_id,
        "licensee": licensee,
        "tier": resolved_tier.value,
        "issued_at": int(time.time()),
        "expires_at": expires_at,
        "max_nodes": max_nodes,
    }
    if extra_features:
        payload["extra_features"] = sorted(set(extra_features))

    raw_payload = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    sig = rust_backend.ed25519_sign(ed25519_seed, raw_payload)
    return f"SSLC2.{_b64u_encode(raw_payload)}.{_b64u_encode(sig)}"


def verify_license(
    token: str | None,
    signing_secret: bytes | str | None = None,
    public_key: bytes | str | None = None,
    now: int | None = None,
) -> LicenseInfo:
    """Verify an offline commercial license token (`SSLC2` Ed25519 or `SSLC` HMAC-SHA256)."""
    if not token or not token.strip():
        return community_license()

    parts = token.strip().split(".")
    if len(parts) != 3 or parts[0] not in ("SSLC", "SSLC2"):
        return LicenseInfo(
            valid=False,
            tier=LicenseTier.COMMUNITY,
            licensee="",
            license_id="",
            expires_at=None,
            max_nodes=None,
            features=frozenset(),
            reason="invalid_format",
        )

    is_ed25519 = parts[0] == "SSLC2"

    try:
        raw_payload = _b64u_decode(parts[1])
        provided_sig = _b64u_decode(parts[2])
    except Exception:
        return LicenseInfo(
            valid=False,
            tier=LicenseTier.COMMUNITY,
            licensee="",
            license_id="",
            expires_at=None,
            max_nodes=None,
            features=frozenset(),
            reason="invalid_encoding",
        )

    if is_ed25519:
        from sqlite_sync import rust_backend

        raw_pub = public_key if public_key is not None else os.environ.get(
            "SQLITE_SYNC_LICENSE_PUBKEY", ""
        )
        if not raw_pub:
            return LicenseInfo(
                valid=False,
                tier=LicenseTier.COMMUNITY,
                licensee="",
                license_id="",
                expires_at=None,
                max_nodes=None,
                features=frozenset(),
                reason="missing_verification_pubkey",
            )
        if not rust_backend.ed25519_verify(raw_pub, raw_payload, provided_sig):
            return LicenseInfo(
                valid=False,
                tier=LicenseTier.COMMUNITY,
                licensee="",
                license_id="",
                expires_at=None,
                max_nodes=None,
                features=frozenset(),
                reason="invalid_signature",
            )
    else:
        raw_secret = signing_secret if signing_secret is not None else os.environ.get(
            "SQLITE_SYNC_LICENSE_SECRET", ""
        )
        secret_bytes = raw_secret.encode("utf-8") if isinstance(raw_secret, str) else raw_secret
        if not secret_bytes:
            return LicenseInfo(
                valid=False,
                tier=LicenseTier.COMMUNITY,
                licensee="",
                license_id="",
                expires_at=None,
                max_nodes=None,
                features=frozenset(),
                reason="missing_verification_secret",
            )
        expected_sig = hmac.new(secret_bytes, raw_payload, hashlib.sha256).digest()
        if not hmac.compare_digest(provided_sig, expected_sig):
            return LicenseInfo(
                valid=False,
                tier=LicenseTier.COMMUNITY,
                licensee="",
                license_id="",
                expires_at=None,
                max_nodes=None,
                features=frozenset(),
                reason="invalid_signature",
            )

    try:
        payload = json.loads(raw_payload.decode("utf-8"))
        tier = LicenseTier(payload["tier"])
        licensee = str(payload["licensee"])
        license_id = str(payload["id"])
        expires_at = payload.get("expires_at")
        max_nodes = payload.get("max_nodes")
        extra = frozenset(payload.get("extra_features") or [])
    except Exception:
        return LicenseInfo(
            valid=False,
            tier=LicenseTier.COMMUNITY,
            licensee="",
            license_id="",
            expires_at=None,
            max_nodes=None,
            features=frozenset(),
            reason="invalid_payload",
        )

    current_ts = int(time.time()) if now is None else now
    if expires_at is not None and current_ts > int(expires_at):
        return LicenseInfo(
            valid=False,
            tier=tier,
            licensee=licensee,
            license_id=license_id,
            expires_at=int(expires_at),
            max_nodes=max_nodes,
            features=frozenset(),
            reason="expired",
        )

    return LicenseInfo(
        valid=True,
        tier=tier,
        licensee=licensee,
        license_id=license_id,
        expires_at=int(expires_at) if expires_at is not None else None,
        max_nodes=int(max_nodes) if max_nodes is not None else None,
        features=TIER_FEATURES[tier] | extra,
        reason="ok",
    )


def get_active_license() -> LicenseInfo:
    """Resolve active license from SQLITE_SYNC_LICENSE_KEY / _PUBKEY / _SECRET."""
    return verify_license(
        os.environ.get("SQLITE_SYNC_LICENSE_KEY"),
        signing_secret=os.environ.get("SQLITE_SYNC_LICENSE_SECRET"),
        public_key=os.environ.get("SQLITE_SYNC_LICENSE_PUBKEY"),
    )
