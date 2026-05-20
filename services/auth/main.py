"""Auth Service FastAPI app.

Implements the two endpoints from the design doc:
  POST /auth/verify  — check credentials against UserDB
  POST /auth/token   — mint a signed JWT

Plus POST /auth/register for dev-time user seeding.

This service is INTERNAL — it's called by the User Service, not by clients
directly. The User Service's public /api/login endpoint chains verify+token
internally.
"""
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException, status
from sqlalchemy.orm import Session

from services.auth import security
from services.auth.database import Base, engine, get_db
from services.auth.models import User
from services.auth.schemas import (
    RegisterRequest,
    TokenRequest,
    TokenResponse,
    VerifyRequest,
    VerifyResponse,
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    Base.metadata.create_all(bind=engine)
    yield


app = FastAPI(title="MR Auth Service", lifespan=lifespan)


@app.post("/auth/register", status_code=201)
def register(body: RegisterRequest, db: Session = Depends(get_db)) -> dict:
    """Dev-only: create a user. In production this would be behind an admin
    auth check or replaced with a proper signup flow."""
    existing = db.query(User).filter(User.username == body.username).one_or_none()
    if existing is not None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT, detail="username already exists"
        )
    user = User(
        username=body.username, hashed_password=security.hash_password(body.password)
    )
    db.add(user)
    db.commit()
    db.refresh(user)
    return {"user_id": str(user.id), "username": user.username}


@app.post("/auth/verify", response_model=VerifyResponse)
def verify(body: VerifyRequest, db: Session = Depends(get_db)) -> VerifyResponse:
    """Check credentials. Returns user_id on success, 401 on failure.

    The design doc's error scenario specifies that invalid credentials
    produce a 401 at the User Service layer; we return 401 from here and
    the User Service passes it through.
    """
    user = db.query(User).filter(User.username == body.username).one_or_none()
    if user is None or not security.verify_password(body.password, user.hashed_password):
        # Same error for "no such user" and "wrong password" to avoid
        # leaking which usernames exist.
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED, detail="invalid credentials"
        )
    return VerifyResponse(user_id=user.id, username=user.username)


@app.post("/auth/token", response_model=TokenResponse)
def token(body: TokenRequest) -> TokenResponse:
    """Mint a JWT. The design doc has this as a separate call so that verify
    and token can be swapped out independently — e.g. replace verify with an
    external IdP but keep local token signing.
    """
    access, expires = security.create_access_token(
        subject=body.username, user_id=str(body.user_id), scopes=body.scopes
    )
    return TokenResponse(access_token=access, expires_in=expires)
