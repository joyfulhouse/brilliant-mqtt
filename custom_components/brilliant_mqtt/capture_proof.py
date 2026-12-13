"""Preserve one verified fixed-layout capture under the existing command fence."""

from __future__ import annotations

from . import panel_ops

HISTORICAL = "77082307e3d869ec7ab5342322da8a3bc96e2dc68ad95f4b30f240213fc027c0"
CURRENT = "15d838190e2e12cc20a7d848f4e6d95afa2633f915da4e655c2053c55e98e1b9"
REFUSALS = frozenset(
    {
        "renameat2_unavailable",
        "capture_inventory_conflict",
        "capture_proof_failed",
        "incumbent_proof_failed",
        "capture_move_refused",
    }
)


async def command(mode: str, evidence: dict[str, str]) -> str:
    """Send only fixed code and public evidence, never a supplied path or file body."""
    action = f"mode = {mode!r}\nproof = {evidence!r}\n" + _PROOF
    return panel_ops._identity_command(
        await panel_ops._identity_source(), action, "BRILLIANT_CAPTURE_PROOF"
    ).replace(f"{panel_ops._PANEL_PYTHON} - ", f"{panel_ops._PANEL_PYTHON} -I -S - ", 1)


_PROOF = r"""
import ctypes, signal, subprocess
from contextlib import ExitStack

signal.alarm(100)
root = Path('/var/brilliant-mqtt')
environment = Path('/etc/brilliant-mqtt.env')
units = Path('/etc/systemd/system')
rollback = root / '.rollback'
vault = root.with_name('brilliant-mqtt-preserved')
identifier = proof['capture_id']
verify = mode == 'verify_only'
location = (vault if verify else rollback) / identifier
max_bytes = 32 * 1024 * 1024
max_entries = 4096
limits = dict(maximum_bytes=max_bytes, maximum_entries=max_entries, capture_seconds=120)

def require(condition):
    if not condition:
        raise ValueError()

def exists(path):
    try:
        path.lstat()
    except FileNotFoundError:
        return False
    return True

def directory(path, private=True):
    info = path.lstat()
    require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.geteuid())
    require(info.st_dev == root.parent.lstat().st_dev)
    require(not info.st_mode & 0o022)
    if private:
        require(stat.S_IMODE(info.st_mode) == 0o700)
    return info

def regular(path, maximum, private=True):
    info = path.lstat()
    require(stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid())
    require(info.st_nlink == 1 and 0 < info.st_size <= maximum)
    if private:
        require(stat.S_IMODE(info.st_mode) == 0o600)
    return info

def inventory():
    directory(root.parent, False)
    directory(root, False)
    directory(rollback)
    require(os.listdir(rollback) == ([] if verify else [identifier]))
    if exists(vault):
        directory(vault)
        require(os.listdir(vault) == ([identifier] if verify else []))
    else:
        require(not verify)
    require(not exists(root / 'current') and not exists(root / '.rollback-retained'))
    releases = root / 'releases'
    if exists(releases):
        directory(releases, False)
        with os.scandir(releases) as entries:
            for index, item in enumerate(entries):
                require(index < 256 and not item.name.startswith('.'))
                directory(Path(item.path), False)
                require(not exists(Path(item.path) / '.rollback-retained'))
    records = root / '.release-identities'
    directory(records)
    require(not any(name.startswith('.identity-') for name in os.listdir(records)))
    require(not any(name.startswith('.release-') and name.endswith('.tmp')
                    for name in os.listdir(root)))
    if proof['audit']:
        for prefix in ('auto-admit-', 'override-'):
            require(not exists(records / (prefix + proof['audit'] + '.json')))
    for base in _baseline_roots(root):
        require(not any(name.startswith(base.name + '.restore-')
                        for name in os.listdir(base.parent)))
    directory(location)
    require(sorted(os.listdir(location)) == ['baseline.tar', 'complete.json'])

def panel_env(content, deployment):
    require(_stock_environment(content))
    fields = dict(line.split('=', 1) for line in content.splitlines() if '=' in line)
    for name, expected in [('BRILLIANT_PANEL', proof['panel']),
                           ('BRILLIANT_DEPLOYMENT_ID', deployment)]:
        require(fields[name] in (expected, '"' + expected + '"'))

def bridge(version, ordinal, digest, deployment):
    return dict(version=version, release_ordinal=ordinal, digest=digest,
                deployment_id=deployment, layout='legacy_fixed')

def live():
    selection = _selection_evidence(root, 'bridge', units, environment)
    require(isinstance(selection, _SelectionEvidence) and selection.layout == 'legacy_fixed')
    regular(environment, 65536)
    panel_env(_qualification_file(environment)[0], proof['deployment_id'])
    version_info = regular(root / 'VERSION', 128, False)
    require(_qualification_file(root / 'VERSION')[0].strip() == '0.17.1')
    expected = bridge('0.17.1', 13, proof['current_bridge_sha256'], proof['deployment_id'])
    record = root / '.release-identities' / 'bridge.json'
    record_info = regular(record, 16384)
    require(_qualification_file(record)[0].encode() == canonical(expected))
    require(code_digest(root, 'bridge') == expected['digest'])
    status = subprocess.run(['systemctl','show','brilliant-mqtt','-p','ActiveState',
                             '-p','SubState','-p','NRestarts'], capture_output=True,
                            check=True, timeout=5, text=True)
    fields = dict(line.split('=', 1) for line in status.stdout.splitlines() if line)
    require(fields['ActiveState'] == 'active' and fields['SubState'] == 'running')
    require(fields['NRestarts'].isdigit())
    require(selection == _selection_evidence(root, 'bridge', units, environment))
    require(_same_stable_file(version_info, (root / 'VERSION').lstat()))
    require(_same_stable_file(record_info, record.lstat()))

def digest(data):
    return hashlib.sha256(data).hexdigest()

def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()

def validate_archive(source, manifest):
    files = manifest['files']
    roots = manifest['roots']
    require(isinstance(files, dict) and 0 < len(files) <= max_entries)
    require(all(name in files for name in roots))
    expected = {name for name, item in files.items() if item != {'kind':'absent'}}
    require(all(name in roots for name in files.keys() - expected))
    contents = {}
    code = {}
    identity = root / '.release-identities' / 'bridge.json'
    targets = {environment, root / 'VERSION', identity}
    total = 0
    with tarfile.open(fileobj=source, mode='r:') as archive:
        for member in archive:
            require(not member.name.startswith('/') and _safe_name(member.name))
            name = '/' + member.name
            path = Path(name)
            require(name in expected and str(path) == name and '..' not in path.parts)
            expected.remove(name)
            if name not in roots:
                require(files[str(path.parent)]['kind'] == 'directory')
            metadata = files[name]
            require(member.mode == metadata['mode'] and type(metadata['mode']) is int)
            if member.type == tarfile.DIRTYPE:
                require(metadata == dict(kind='directory', mode=member.mode) and not member.size)
                continue
            require(member.type in (tarfile.REGTYPE, tarfile.AREGTYPE) and not member.sparse)
            require(0 <= member.size <= max_bytes - total)
            total += member.size
            require(type(metadata['size']) is int)
            with archive.extractfile(member) as stream:
                if path in targets:
                    require(member.size <= 65536)
                    contents[path] = stream.read()
                    value = digest(contents[path])
                else:
                    hasher = hashlib.sha256()
                    while chunk := stream.read(65536):
                        hasher.update(chunk)
                    value = hasher.hexdigest()
            require(metadata == dict(kind='file', mode=member.mode, size=member.size, digest=value))
            if (root / 'app' in path.parents or root / 'vendor' in path.parents):
                relative = path.relative_to(root)
                if '__pycache__' not in relative.parts and relative.suffix not in {'.pyc','.pyo'}:
                    code[str(relative)] = value
        source.seek(archive.offset)
        trailer = source.read(2 * tarfile.RECORDSIZE)
        require(1024 <= len(trailer) <= tarfile.RECORDSIZE + 512 and not any(trailer))
        require(source.tell() % tarfile.RECORDSIZE == 0 and not source.read(1))
    require(not expected and code)
    wire = ''.join(f'{name}\t{code[name]}\n' for name in sorted(code))
    require(digest(wire.encode()) == proof['historical_bridge_sha256'])
    historical = manifest['identities']['bridge']
    require(contents[identity] == canonical(historical))
    require(contents[root / 'VERSION'].strip() == b'0.11.4')
    require(files[str(environment)]['mode'] == files[str(identity)]['mode'] == 0o600)
    panel_env(contents[environment].decode(), historical['deployment_id'])

def prove():
    marker = location / 'complete.json'
    archive = location / 'baseline.tar'
    revision = {marker: regular(marker, 2 * 1024 * 1024),
                archive: regular(archive, max_bytes + max_entries * 2048 + 10240)}
    with os.fdopen(os.open(marker, _FILE_FLAGS | os.O_NONBLOCK), 'rb') as source:
        require(_same_stable_file(revision[marker], os.fstat(source.fileno())))
        encoded = source.read(2 * 1024 * 1024 + 1)
    require(digest(encoded) == proof['manifest_sha256'])
    data = json.loads(encoded)
    require(canonical(data) == encoded)
    require(set(data) == {'identifier','files','roots','release_target','pinned',
                          'archive_digest','identities','limits'})
    require(data['identifier'] == identifier and data['archive_digest'] == proof['archive_sha256'])
    require(data['release_target'] is None and data['pinned'] == {})
    require(data['roots'] == [str(path) for path in _baseline_roots(root)])
    require(canonical(data['limits']) == canonical(limits))
    identities = data['identities']
    require(set(identities) == set(CORE_TREES))
    old = identities['bridge']['deployment_id']
    require(old == proof['historical_deployment_id'] and old != proof['deployment_id'])
    require(canonical(identities['bridge']) == canonical(
        bridge('0.11.4', 6, proof['historical_bridge_sha256'], old)))
    for item in identities.values():
        if item is not None:
            require(item['layout'] == 'legacy_fixed' and item['deployment_id'] == old)
    with os.fdopen(os.open(archive, _FILE_FLAGS | os.O_NONBLOCK), 'rb') as source:
        require(_same_stable_file(revision[archive], os.fstat(source.fileno())))
        hasher = hashlib.sha256()
        while chunk := source.read(65536):
            hasher.update(chunk)
        require(hasher.hexdigest() == data['archive_digest'])
        source.seek(0)
        validate_archive(source, data)
    return revision

def main_preserve():
    failure = 'renameat2_unavailable'
    try:
        rename = ctypes.CDLL(None, use_errno=True).renameat2
        rename.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int,
                           ctypes.c_char_p, ctypes.c_uint]
        require(rename(-1, b'source', -1, b'target', 1) == -1 and ctypes.get_errno() == errno.EBADF)
        failure = 'capture_inventory_conflict'
        require(mode in ('preflight', 'isolate', 'verify_only'))
        require(re.fullmatch('[0-9a-f]{32}', identifier))
        inventory()
        failure = 'capture_proof_failed'
        initial = location.lstat()
        revisions = prove()
        failure = 'incumbent_proof_failed'
        live()
        failure = 'capture_inventory_conflict'
        inventory()
        with ExitStack() as stack:
            def opened(path):
                descriptor, info = _open_directory_path(path, 'private directory')
                stack.callback(os.close, descriptor)
                require(_same_object(info, directory(path)))
                return descriptor
            source_fd = opened(rollback)
            if mode == 'isolate' and not exists(vault):
                vault.mkdir(mode=0o700)
                _sync_directory(vault.parent)
            dest_fd = opened(vault) if exists(vault) else None
            inventory()
            for path, info in revisions.items():
                require(_same_stable_file(info, path.lstat()))
            require(_same_stable_directory(initial, location.lstat()))
            if mode != 'isolate':
                return 'verified' if verify else 'eligible'
            require(os.path.samestat(os.fstat(source_fd), directory(rollback)))
            require(os.path.samestat(os.fstat(dest_fd), directory(vault)))
            name = identifier.encode('ascii')
            if rename(source_fd, name, dest_fd, name, 1) != 0:
                return 'capture_move_refused'
            failure = 'capture_move_uncertain'
            os.fsync(source_fd)
            os.fsync(dest_fd)
            require(not os.listdir(source_fd) and os.listdir(dest_fd) == [identifier])
            require(os.path.samestat(initial, directory(vault / identifier)))
            for path, info in revisions.items():
                require(_same_stable_file(info, (vault / identifier / path.name).lstat()))
            return 'isolated'
    except Exception:
        return failure

print(main_preserve())
"""
