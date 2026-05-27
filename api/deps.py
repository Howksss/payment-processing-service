from fastapi import Header, HTTPException
from app.settings import get_settings


async def verify_api_key(x_api_key: str = Header(...)) -> None:
    """Validate X-API-Key header against static key from settings (D-08)."""
    settings = get_settings()
    if x_api_key != settings.API_KEY:
        raise HTTPException(
            status_code=401,
            detail="Invalid or missing API key",
            headers={"WWW-Authenticate": "API-Key"},
        )
