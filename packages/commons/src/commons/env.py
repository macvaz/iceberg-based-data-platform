import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def load_env_file(path: Path = PROJECT_ROOT / ".env") -> None:
    """Load KEY=VALUE entries from a project environment file without overriding values."""
    if not path.is_file():
        return
    for raw_line in path.read_text().splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip())


def required_env(name: str) -> str:
    """Get a required environment variable."""
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Required environment variable is missing: {name}")
    return value


def get_s3_storage_options() -> dict[str, str]:
    """Build S3 object-store options from the environment."""
    load_env_file()
    return {
        "endpoint": required_env("AWS_ENDPOINT_URL_S3"),
        "aws_access_key_id": required_env("AWS_ACCESS_KEY_ID"),
        "aws_secret_access_key": required_env("AWS_SECRET_ACCESS_KEY"),
        "region": required_env("AWS_REGION"),
        "allow_http": "true",
    }
