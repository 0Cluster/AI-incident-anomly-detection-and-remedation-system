"""Trusted local bearer authentication.

The request body never supplies tenant identity. The bearer token is checked
against a server-side secret and mapped to a tenant in server configuration.
This is a local slice, not a production identity provider.
"""

from __future__ import annotations

import secrets
from dataclasses import dataclass
from typing import Annotated

from fastapi import Depends, HTTPException, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from ai_analyst.config import Settings
from ai_analyst.models import AuthContext

_bearer = HTTPBearer(auto_error=False, scheme_name="AiAnalystBearer")


@dataclass(frozen=True)
class Authenticator:
    token: str
    tenant_id: str

    def authenticate(self, credentials: HTTPAuthorizationCredentials | None) -> AuthContext:
        if credentials is None or credentials.scheme.lower() != "bearer":
            raise _unauthorized()
        if not secrets.compare_digest(credentials.credentials, self.token):
            raise _unauthorized()
        return AuthContext(tenant_id=self.tenant_id)


def _unauthorized() -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail={"code": "unauthorized", "message": "A valid bearer token is required."},
        headers={"WWW-Authenticate": "Bearer"},
    )


def authenticator_from_settings(settings: Settings) -> Authenticator:
    if settings.auth_token is None:
        raise ValueError("AI_ANALYST_AUTH_TOKEN is required to run the API")
    return Authenticator(
        token=settings.auth_token.get_secret_value(),
        tenant_id=settings.auth_tenant,
    )


async def get_auth_context(
    request: Request,
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(_bearer)],
) -> AuthContext:
    authenticator: Authenticator = request.app.state.authenticator
    return authenticator.authenticate(credentials)
