"""Internal URL helpers shared by HTTP connectors."""

from urllib.parse import urlsplit, urlunsplit


def safe_uri_for_logging(raw_uri: str) -> str:
    """Return a diagnostic URI without credentials, query values, or fragments."""
    try:
        parsed = urlsplit(raw_uri)
        hostname = parsed.hostname
        port = parsed.port
    except ValueError:
        return "<invalid URI>"
    if parsed.scheme not in {"http", "https"} or not hostname:
        return "<invalid URI>"
    display_host = f"[{hostname}]" if ":" in hostname else hostname
    netloc = f"{display_host}:{port}" if port is not None else display_host
    return urlunsplit((parsed.scheme, netloc, parsed.path, "", ""))
