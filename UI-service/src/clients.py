import httpx
from config import AUTH_SERVICE, MANAGER_SERVICE

async def login_user(username: str, password: str):
    '''async with httpx.AsyncClient() as client:
        r = await client.post(
            f"{AUTH_SERVICE}/login",
            json={"username": username, "password": password}
        )
        return r.json()'''
    return { # dummy data for testing purposes
        "access_token": "dummy-jwt-token",
        "token_type": "bearer",
        "username": username
    }


async def submit_job(data: dict[str, str], token: str):
    async with httpx.AsyncClient() as client:
        r = await client.post(
            f"{MANAGER_SERVICE}/jobs",
            json=data,
            headers={"Authorization": f"Bearer {token}"}
        )
        return r.json()