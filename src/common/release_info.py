"""Small cached release identity. No Git commands or network on request paths."""
import json
import re
from functools import lru_cache
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


@lru_cache(maxsize=4)
def release_info(root=ROOT):
    root = Path(root)
    result = {'version': 'development', 'revision': '', 'built_at': '', 'target': 'source'}
    try:
        version = (root / 'VERSION').read_text(encoding='utf-8').strip()
        if re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9.+-]{0,63}', version):
            result['version'] = version
        path = root / 'build-info.json'
        if path.is_file() and path.stat().st_size <= 256 * 1024:
            data = json.loads(path.read_text(encoding='utf-8'))
            if data.get('schema') == 1 and data.get('version') == result['version']:
                revision = data.get('revision', '')
                if isinstance(revision, str) and re.fullmatch(r'[a-f0-9]{40,64}', revision):
                    result['revision'] = revision
                for key in ('built_at', 'target'):
                    value = data.get(key, '')
                    if isinstance(value, str) and re.fullmatch(r'[A-Za-z0-9:+. -]{1,64}', value):
                        result[key] = value
    except (OSError, ValueError, AttributeError):
        pass
    return result
