import os


def load_env_from_dotenv(path: str = ".env") -> None:
    """
    Minimal .env loader (no external deps). Parses KEY=VALUE lines and sets os.environ
    if a key is not already set. Lines starting with '#' are ignored. Quoted values
    (single or double) are unwrapped. Whitespace around keys and values is trimmed.
    """
    try:
        if not os.path.isfile(path):
            return
        with open(path, "r", encoding="utf-8") as f:
            for raw_line in f:
                line = raw_line.strip()
                if not line or line.startswith("#"):
                    continue
                if "=" not in line:
                    continue
                key, value = line.split("=", 1)
                key = key.strip()
                value = value.strip()
                if (value.startswith("\"") and value.endswith("\"")) or (
                    value.startswith("'") and value.endswith("'")
                ):
                    value = value[1:-1]
                if key and key not in os.environ:
                    os.environ[key] = value
    except Exception:
        # Fail silently; environment-based configs should not crash app startup
        return


