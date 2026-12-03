"""Allowlisted portable packaging; never copy local credentials or trading state."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]
PACKAGE = ROOT / 'dist/ArbitrageDesk'


def source_hashes(package):
    result = {}
    for path in sorted(package.rglob('*')):
        relative = path.relative_to(package)
        if relative.parts[0] in ('python', 'data', 'logs', '.run') or '__pycache__' in relative.parts:
            continue
        if relative.as_posix() == 'build-info.json' or path.suffix == '.pyc':
            continue
        if path.is_symlink():
            raise ValueError('Package source cannot contain symbolic links')
        if path.is_file():
            result[relative.as_posix()] = hashlib.sha256(path.read_bytes()).hexdigest()
    return result


def source_digest(hashes):
    return hashlib.sha256(json.dumps(hashes, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def write_build_info(root, package):
    revision, dirty = '', True
    try:
        revision = subprocess.check_output(['git', '-C', str(root), 'rev-parse', '--verify', 'HEAD'],
                                           stderr=subprocess.DEVNULL, timeout=5).decode().strip()
        dirty = bool(subprocess.check_output(['git', '-C', str(root), 'status', '--porcelain'],
                                            stderr=subprocess.DEVNULL, timeout=5).strip())
    except (OSError, subprocess.SubprocessError):
        pass
    hashes = source_hashes(package)
    info = {'schema': 1, 'version': (package / 'VERSION').read_text(encoding='utf-8').strip(),
            'revision': revision, 'dirty': dirty, 'target': 'windows-x64',
            'built_at': datetime.now(timezone.utc).isoformat(),
            'source_sha256': source_digest(hashes), 'files': hashes}
    (package / 'build-info.json').write_text(json.dumps(info, indent=2) + '\n', encoding='utf-8')


def verify(package=PACKAGE):
    info = json.loads((package / 'build-info.json').read_text(encoding='utf-8'))
    hashes = source_hashes(package)
    if (info.get('schema') != 1 or info.get('files') != hashes or
            info.get('source_sha256') != source_digest(hashes) or
            info.get('version') != (package / 'VERSION').read_text(encoding='utf-8').strip()):
        raise ValueError('Package source checksum mismatch')
    return info


def stage(root=ROOT, package=PACKAGE):
    if package.exists():
        raise ValueError('Package directory already exists; remove dist/ArbitrageDesk before rebuilding')
    package.mkdir(parents=True)
    # Deliberate source allowlist, independent of Git ignore rules.
    for directory in ('src', 'scripts', 'browser_extension'):
        shutil.copytree(root / directory, package / directory,
            ignore=shutil.ignore_patterns('__pycache__', '*.pyc', '*.log', '*.har', '.DS_Store', '*.local.*', '*.arbbackup'))
    for name in ('VERSION', 'main.py', 'start-windows.cmd', 'stop-windows.cmd', 'README.md',
                 'requirements-windows.txt', 'requirements-runtime.txt', 'requirements-execution.txt'):
        shutil.copyfile(root / name, package / name)
    (package / 'config').mkdir()
    for name in ('config.example.yaml', 'variational-execution.example.json'):
        shutil.copyfile(root / 'config' / name, package / 'config' / name)
    # Recreate the downloadable read-only extension from tracked source.
    static = package / 'src/web/static'
    if static.is_dir():
        shutil.make_archive(str(static / 'variational-quote-bridge'), 'zip',
                            root_dir=package / 'browser_extension')
    (package / 'docs').mkdir()
    for name in ('windows-package.md', 'customer-acceptance.md'):
        shutil.copyfile(root / 'docs' / name, package / 'docs' / name)
    write_build_info(root, package)


def configure(package=PACKAGE):
    files = list((package / 'python').glob('python*._pth'))
    if len(files) != 1:
        raise ValueError('Expected one official embedded Python path file')
    # Run source scripts and verifiers from the same portable interpreter.
    files[0].write_text('python312.zip\n.\nLib/site-packages\n..\nimport site\n', encoding='utf-8')
    profile = json.loads((package / 'config/variational-execution.example.json').read_text(encoding='utf-8'))
    if profile.get('live_enabled') is not False or profile.get('account_verified') is not False:
        raise ValueError('Example profile must disable trading')


def archive(package=PACKAGE):
    verify(package)
    forbidden = [p for p in package.rglob('*') if p.is_file() and (
        p.name == '.env' or p.name.endswith(('.sqlite', '.db', '.har', '.jsonl', '.local.json', '.arbbackup'))
        or p.relative_to(package).parts[0] in ('data', 'logs', '.run'))]
    if forbidden:
        raise ValueError('Runtime or private files found in package')
    output = Path(shutil.make_archive(str(package.parent / 'ArbitrageDesk-windows-x64'), 'zip',
                                     root_dir=package.parent, base_dir=package.name))
    digest = hashlib.file_digest if hasattr(hashlib, 'file_digest') else None
    with output.open('rb') as stream:
        if digest:
            checksum = digest(stream, 'sha256').hexdigest()
        else:
            hasher = hashlib.sha256()
            for block in iter(lambda: stream.read(1024 * 1024), b''):
                hasher.update(block)
            checksum = hasher.hexdigest()
    output.with_suffix('.zip.sha256').write_text(checksum + '  ' + output.name + '\n', encoding='ascii')
    return str(output)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('stage', 'configure', 'verify', 'archive'))
    args = parser.parse_args()
    if args.action == 'stage':
        stage()
    elif args.action == 'configure':
        configure()
    elif args.action == 'verify':
        verify()
    else:
        print(archive())
