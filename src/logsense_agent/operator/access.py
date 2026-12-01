"""Verify deployment-issued access tokens against local operator policy."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from math import isfinite
import re
from time import time
from types import MappingProxyType

import jwt
from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.primitives.serialization import load_pem_public_key
from cryptography.hazmat.primitives.asymmetric.rsa import RSAPublicKey


_BEARER = re.compile(r"(?i:Bearer) +([A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+){2})")
_MAX_AUTHORIZATION_BYTES = 16 * 1024
_MAX_LIFETIME = 15 * 60
_LEEWAY = 30
_UNSUPPORTED_HEADERS = frozenset({"jku", "jwk", "x5u", "x5c", "crit", "b64"})


@dataclass(frozen=True, slots=True)
class Grant:
    capabilities: frozenset[str]
    scopes: frozenset[tuple[str, str | None]]
    evidence_fields: frozenset[str]

    def allows_scope(self, source: str, environment: str | None) -> bool:
        """Check exact membership; None grants unclassified data, not a wildcard."""
        return (source, environment) in self.scopes


@dataclass(frozen=True, slots=True)
class Principal:
    subject: str
    issuer: str
    grant: Grant


class AccessError(Exception):
    """Public failure contract: 401 unauthorized or 403 forbidden, with safe text."""

    def __init__(self, *, forbidden: bool = False) -> None:
        self.status_code = 403 if forbidden else 401
        self.code = "forbidden" if forbidden else "unauthorized"
        super().__init__("Access denied." if forbidden else "Valid Bearer credentials are required.")


@dataclass(frozen=True, slots=True)
class Access:
    issuer: str
    audience: str
    keys: Mapping[str, bytes] = field(repr=False)
    grants: Mapping[str, Grant] = field(repr=False)
    policy_revision: str
    _verification_keys: Mapping[str, RSAPublicKey] = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        if not all(name.strip() for name in (self.issuer, self.audience, self.policy_revision)):
            raise ValueError("Invalid operator access policy.")
        keys = dict(self.keys)
        verification_keys = {}
        for kid, pem in keys.items():
            try:
                key = load_pem_public_key(pem)
            except (TypeError, ValueError, UnsupportedAlgorithm):
                raise ValueError("Invalid operator signing key.") from None
            if not kid or not isinstance(key, RSAPublicKey) or key.key_size < 2048:
                raise ValueError("Invalid operator signing key.")
            verification_keys[kid] = key
        object.__setattr__(self, "keys", MappingProxyType(keys))
        object.__setattr__(self, "grants", MappingProxyType(dict(self.grants)))
        object.__setattr__(self, "_verification_keys", MappingProxyType(verification_keys))

    def authenticate(self, authorization: str | None) -> Principal:
        """Validate one Bearer header and resolve its subject in the issuer's local policy."""
        if authorization is None or len(authorization) > _MAX_AUTHORIZATION_BYTES:
            raise AccessError()
        match = _BEARER.fullmatch(authorization)
        if match is None:
            raise AccessError()
        token = match[1]

        try:
            header = jwt.get_unverified_header(token)
            kid = header.get("kid")
            if (
                header.get("typ") != "at+jwt"
                or header.get("alg") != "RS256"
                or not isinstance(kid, str)
                or _UNSUPPORTED_HEADERS.intersection(header)
            ):
                raise AccessError()
            key = self._verification_keys.get(kid)
            if key is None:
                raise AccessError()
            claims = jwt.decode(
                token,
                key,
                algorithms=["RS256"],
                issuer=self.issuer,
                audience=self.audience,
                options={
                    "require": ["iss", "aud", "sub", "iat", "nbf", "exp"],
                    "verify_iat": False,
                    "verify_nbf": False,
                    "verify_exp": False,
                },
            )
        except (jwt.PyJWTError, ValueError, TypeError, RecursionError):
            raise AccessError() from None

        # PyJWT coerces time claims to integers; require real, finite NumericDates instead.
        issued, not_before, expires = (claims[name] for name in ("iat", "nbf", "exp"))
        for value in (issued, not_before, expires):
            if type(value) not in (int, float) or (isinstance(value, float) and not isfinite(value)):
                raise AccessError()
        now = time()
        if (
            issued > now + _LEEWAY
            or not_before > now + _LEEWAY
            or expires <= now - _LEEWAY
            or expires <= max(issued, not_before)
            or expires > issued + _MAX_LIFETIME
        ):
            raise AccessError()

        subject = claims["sub"]
        if claims["iss"] != self.issuer or not isinstance(subject, str) or not subject.strip():
            raise AccessError()
        grant = self.grants.get(subject)
        if grant is None:
            raise AccessError(forbidden=True)
        return Principal(subject, self.issuer, grant)
