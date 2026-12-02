"""
Shared compact JSON formatter.

Simple objects are kept on one line; array elements and nested complex objects
are rendered with line breaks and indentation.  All primitive escaping is
delegated to the standard library ``json`` module.
"""
import json
from typing import Any


def compact_json(data: Any, indent: int = 0) -> str:
    """
    Render data as compact-but-readable JSON.

    - Simple objects (all primitive values) are placed on a single line.
    - Each array element is placed on its own line.
    - Complex objects use line breaks and indentation.

    The structure (commas, line breaks, indentation) is built manually, but
    every key and primitive value is serialized by :func:`json.dumps`, so
    escaping is handled correctly.
    """
    pad = "  " * indent
    pad_inner = "  " * (indent + 1)

    if isinstance(data, dict):
        if not data:
            return "{}"
        all_simple = all(not isinstance(v, (dict, list)) for v in data.values())
        if all_simple:
            items = ', '.join(
                f'{json.dumps(k, ensure_ascii=False)}: {json.dumps(v, ensure_ascii=False)}'
                for k, v in data.items()
            )
            return '{' + items + '}'
        items = ',\n'.join(
            f'{pad_inner}{json.dumps(k, ensure_ascii=False)}: {compact_json(v, indent + 1)}'
            for k, v in data.items()
        )
        return '{\n' + items + '\n' + pad + '}'
    elif isinstance(data, list):
        if not data:
            return "[]"
        items = ',\n'.join(
            f'{pad_inner}{compact_json(v, indent + 1)}' for v in data
        )
        return '[\n' + items + '\n' + pad + ']'
    else:
        return json.dumps(data, ensure_ascii=False)
