"""Internal parsing for Doris FE addresses in the existing host setting."""

import ipaddress
import re


def parse_doris_endpoints(host: str, default_port: int) -> tuple[tuple[str, int], ...]:
    """Resolve an ordered FE list without changing the public configuration."""
    if not 1 <= default_port <= 65535:
        raise ValueError("Doris port must be between 1 and 65535")

    endpoints = []
    for item in host.split(","):
        item = item.strip()
        if not item:
            raise ValueError("Doris host must not contain empty FE addresses")
        if any(character.isspace() or character in "/\\?#@" for character in item):
            raise ValueError("Doris FE addresses must not contain URLs or credentials")

        port = default_port
        if item.startswith("["):
            closing = item.find("]")
            if closing == -1:
                raise ValueError("Doris IPv6 addresses must have matching brackets")
            name = item[1:closing]
            _validate_ipv6(name)
            suffix = item[closing + 1 :]
            if suffix:
                if not suffix.startswith(":"):
                    raise ValueError("Doris IPv6 addresses may only be followed by a port")
                port = _parse_port(suffix[1:])
        elif item.count(":") > 1:
            name = item
            _validate_ipv6(name)
        else:
            name, separator, port_text = item.partition(":")
            if not re.fullmatch(r"[A-Za-z0-9._-]+", name):
                raise ValueError("Doris FE addresses must be hostnames or IP addresses without URLs or credentials")
            if separator:
                port = _parse_port(port_text)

        endpoints.append((name, port))
    return tuple(endpoints)


def _validate_ipv6(host: str) -> None:
    try:
        ipaddress.IPv6Address(host)
    except ipaddress.AddressValueError:
        raise ValueError("Doris IPv6 address is invalid") from None


def _parse_port(value: str) -> int:
    if not re.fullmatch(r"[0-9]+", value) or not 1 <= int(value) <= 65535:
        raise ValueError("Doris FE port must be an integer between 1 and 65535")
    return int(value)
