"""Pydantic schemas for the Auth Service API."""
from typing import List, Optional
from uuid import UUID

from pydantic import BaseModel, Field


class VerifyRequest(BaseModel):
    username: str = Field(min_length=1, max_length=64)
    password: str = Field(min_length=1)


class VerifyResponse(BaseModel):
    user_id: UUID
    username: str


class TokenRequest(BaseModel):
    username: str
    user_id: UUID
    scopes: Optional[List[str]] = None


class TokenResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    expires_in: int


class RegisterRequest(BaseModel):
    """Convenience endpoint for seeding users in dev. Not in the design doc
    but needed to make the whole thing demoable end-to-end."""
    username: str = Field(min_length=1, max_length=64)
    password: str = Field(min_length=6)
