"""One-off 0.51.1 transition. Only reclaim explicitly recoverable Vydno image tags."""
import re
import subprocess
import sys
from pathlib import Path
from shutil import disk_usage

ROOT = Path('/opt/my-cash-flow-bot')
LIVE = 'fb6820a65cdedab54d9d6868df3f8d20131eeb8a'
PREVIOUS = 'bc5d475686d699ff77d07f5ff6076eca49a16f1f'
# December production releases and the abandoned Dec 30 candidate with
# images.tar, release.zip and release-evidence.json in validated-<sha>.
RETIRED = frozenset({
    '082a41a0f7bc875d40c997c60d84bac44d5b99a7',
    '1293993972a35fcf600c6f986b9a8d646bb85bbb',
    '2514b99570e1f22009eefa1f26b3c52087d7b1df',
    '2e75768ae3ca4c46a6b68b9368ae2f230891a0e2',
    '300ac8024f2f380c8bf96a980bd9d6cce1388d71',
    '374b2660ebdbd28e2f888b48de2af1bf6d08736c',
    '42224c35fe6e9286876729d4fdcecabf0e02b92b',
    '51dcbf0cdd17a82cb100b36d775ced7bc5887c1c',
    '558f51a2da1ce6932ea4c080c76cce884cc34fcf',
    '661d7679f177bc35bfa760da3474a9fd8dbeeaf8',
    'a5da017eb13802827519e405def3eb05d312979d',
    'afa8885c917e3bfb17770ed12a7788191df27854',
    'b0743ac501fb8933c3a1a6427349e22f398ee833',
    'b79b44b852937f928be1c4c0b23b7ec85a40b157',
    'c7e3f73397ff5a48919a82771d75c3a43265744a',
    'c89be6230642beceae63929c6e05756adaa021be',
    'd0d0d8c400b97597907a5b3144c2ebac78e09a6d',
    'd2f4acba1ce5b75216986a2889752950aa94feb7',
    'd4b61378a77dc84bbb430cae89094df17a6bb2dc',
    'e146f2d5cfe0f25d8ca59ea33a57dfb0bfb005dc',
    'e49122a53b5afd19f6209a3d6d6d6d398965535f',
    'f6e95130f638adf7e22270464e1364e553459294',
})
SERVICES = ('mcf-admin', 'mcf-bot', 'mcf-nginx')
ID = re.compile(r'sha256:[0-9a-f]{64}')


def docker(*args):
    return subprocess.run(
        ['docker', '--host', 'unix:///var/run/docker.sock', *args],
        check=True, capture_output=True, text=True, timeout=60,
    ).stdout.strip()


def active_monitor(root):
    if ((root / 'current-release').read_text().strip() != LIVE
            or not (root / 'current').is_symlink()
            or (root / 'current').resolve(strict=True) != root / 'releases' / LIVE):
        raise RuntimeError('Unexpected current release')
    monitor = (root / 'monitor' / 'image').read_text().strip()
    if not ID.fullmatch(monitor):
        raise RuntimeError('Unknown monitor image')
    return monitor


def plan(inventory, monitor, candidate):
    if not re.fullmatch('[0-9a-f]{40}', candidate):
        raise ValueError('Invalid release')
    allowed = {f'{service}:{sha}' for service in SERVICES
               for sha in RETIRED - {LIVE, PREVIOUS, candidate}}
    # Shared IDs are retained if any tag is outside the reviewed set.
    by_id = {}
    for line in inventory.splitlines():
        ref, image_id = line.split()
        if not ID.fullmatch(image_id):
            raise ValueError('Incomplete image inventory')
        by_id.setdefault(image_id, set()).add(ref)
    return sorted((ref, image_id) for image_id, tags in by_id.items()
                  if image_id != monitor and tags <= allowed for ref in tags)


def reclaim(candidate, root=ROOT, run=docker):
    monitor = active_monitor(root)
    inventory = run('image', 'ls', '--no-trunc', '--format', '{{.Repository}}:{{.Tag}} {{.ID}}')
    targets = plan(inventory, monitor, candidate)
    before = disk_usage(root)
    print(f'Vydno image inventory eligible_tags={len(targets)} '
          f'total_bytes={before.total} free_before={before.free}', flush=True)
    removed = 0
    for ref, image_id in targets:
        if active_monitor(root) != monitor:
            raise RuntimeError('Monitor changed during cleanup')
        if run('image', 'inspect', '--format', '{{.Id}}', ref) != image_id:
            raise RuntimeError('Image changed during cleanup')
        # Include stopped containers and descendants. Do not remove by ID or force.
        if run('container', 'ls', '--all', '--quiet', '--filter', 'ancestor=' + image_id):
            continue
        run('image', 'rm', '--no-prune', ref)
        removed += 1
    after = disk_usage(root)
    print(f'Vydno image cleanup removed_tags={removed} free_after={after.free} '
          f'net_freed_bytes={after.free - before.free} free_pct={100 * after.free / after.total:.2f}',
          flush=True)
    return after


if __name__ == '__main__':
    if len(sys.argv) != 3 or sys.argv[1] != '--reclaim-december-images':
        raise SystemExit('Explicit production maintenance action required')
    space = reclaim(sys.argv[2])
    # The staging copy already occupies disk. Keep a reserve while loading images.
    if space.free < max(3 * 1024**3, space.total * 0.15):
        raise SystemExit('Insufficient space after maintenance. Services have not been stopped.')
