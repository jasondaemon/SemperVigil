"""Capture one bounded authority window and replay it in network-isolated DEV."""

from argparse import ArgumentParser
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import re
from types import SimpleNamespace
from uuid import uuid4

import psycopg

from . import breach_adapters as adapters
from .breach_fetch import AuthorityFetcher, FetchError, MAX_BYTES, Response, validate_replay_response, validate_url
from .breach_jobs import DEFAULT_LIMIT, dev_enabled, run_check
from .db import get_db_url

MAX_RESPONSES = 32
MAX_CAPTURE_BYTES = 64 * 1024 * 1024
MAX_MANIFEST_BYTES = 128 * 1024


def _private_write(path, data):
    with path.open('xb') as handle:
        path.chmod(0o600)
        handle.write(data)


def capture(source, directory, limit):
    directory.mkdir(mode=0o700)
    authority = AuthorityFetcher(source)
    items = {}
    cached = {}
    total = 0

    def fetch(url, kind):
        nonlocal total
        key = url, kind
        prior = cached.get(key)
        if isinstance(prior, FetchError):
            raise prior
        if prior is not None:
            return prior
        if len(items) >= MAX_RESPONSES:
            raise ValueError('Capture response limit exceeded')
        try:
            response = authority(url, kind)
        except FetchError as exc:
            cached[key] = exc
            items[key] = {'url': url, 'kind': kind, 'error': str(exc)}
            raise
        total += len(response.body)
        if total > MAX_CAPTURE_BYTES:
            raise ValueError('Capture exceeds total byte limit')
        path = directory / response.digest
        if not path.exists():
            _private_write(path, response.body)
        cached[key] = response
        items[key] = {
            'url': url, 'kind': kind, 'response_url': response.url, 'media_type': response.media_type,
            'sha256': response.digest, 'size': len(response.body),
            'etag': response.etag, 'last_modified': response.last_modified,
            'retrieved_at': (response.retrieved_at or datetime.now(timezone.utc)).isoformat(),
        }
        return response

    try:
        notices = adapters.collect(source, fetch, limit)
    except (FetchError, adapters.SourceFormatError):
        notices = []
    for notice in notices:
        if source == 'ca':
            try:
                adapters.california_detail(notice, fetch)
            except FetchError as exc:
                if exc.transient or exc.retry_after:
                    break
            except adapters.SourceFormatError:
                continue
        defer_remaining = False
        for url in notice.document_urls:
            try:
                fetch(url, 'pdf')
            except FetchError as exc:
                if exc.transient or exc.retry_after:
                    defer_remaining = True
                    break
        if defer_remaining:
            break
    manifest = {'source': source, 'limit': limit, 'responses': list(items.values())}
    payload = json.dumps(manifest, sort_keys=True).encode()
    if len(payload) > MAX_MANIFEST_BYTES:
        raise ValueError('Capture manifest exceeds byte limit')
    _private_write(directory / 'manifest.json', payload)
    return {'source': source, 'responses': len(items), 'manifest_sha256': sha256(payload).hexdigest()}


def _read_limited(path, limit):
    with path.open('rb') as handle:
        data = handle.read(limit + 1)
    if len(data) > limit:
        raise ValueError('Captured input exceeds byte limit')
    return data


def replay(directory):
    if not dev_enabled():
        raise ValueError('Breach replay requires DEV intake activation')
    data = _read_limited(directory / 'manifest.json', MAX_MANIFEST_BYTES)
    manifest = json.loads(data)
    source, limit, rows = manifest['source'], manifest['limit'], manifest['responses']
    if (source not in adapters.SOURCE_IDS or type(limit) is not int or not 1 <= limit <= DEFAULT_LIMIT
            or not isinstance(rows, list) or not 1 <= len(rows) <= MAX_RESPONSES):
        raise ValueError('Capture manifest exceeds DEV bounds')
    responses = {}
    capture_receipts = []
    total = 0
    for row in rows:
        key = row['url'], row['kind']
        if key in responses:
            raise ValueError('Duplicate replay request')
        validate_url(source, key[1], key[0])
        if 'error' in row:
            responses[key] = FetchError('Captured authority response was unavailable')
            continue
        digest = row['sha256']
        if not re.fullmatch(r'[0-9a-f]{64}', digest):
            raise ValueError('Invalid capture digest')
        body = _read_limited(directory / digest, MAX_BYTES)
        total += len(body)
        if total > MAX_CAPTURE_BYTES or len(body) != row['size']:
            raise ValueError('Capture size mismatch or total byte limit exceeded')
        retrieved = datetime.fromisoformat(row['retrieved_at'])
        if retrieved.tzinfo is None:
            raise ValueError('Capture retrieval time must include a timezone')
        response = Response(row['response_url'], row['media_type'], body, digest,
                            row['etag'], row['last_modified'], retrieved)
        responses[key] = validate_replay_response(source, *key, response)
        capture_receipts.append({
            'response_url': response.url, 'media_type': response.media_type,
            'sha256': response.digest, 'retrieved_at': retrieved.isoformat(), 'size': len(body),
        })

    def fetch(url, kind):
        response = responses.get((url, kind))
        if response is None:
            raise FetchError('No recorded response for replay request')
        if isinstance(response, FetchError):
            raise response
        return response

    digest = sha256(data).hexdigest()
    job = SimpleNamespace(id=f'operator-replay-{digest}-{uuid4().hex}', payload={'source_id': source, 'limit': limit})
    with psycopg.connect(get_db_url(), application_name='sempervigil-breach-dev-replay') as conn:
        db_name, = conn.execute('SELECT current_database()').fetchone()
        if not re.fullmatch(r'sempervigil_dev(?:_[a-z0-9_]+)?', db_name):
            raise ValueError('Replay database is outside the full-DEV namespace')
        result = run_check(conn, job, replay_fetch=fetch, replay_provenance={
            'manifest_sha256': digest, 'responses': capture_receipts,
        })
    return {'job_id': job.id, 'manifest_sha256': digest, 'result': result}


def main():
    parser = ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    grab = commands.add_parser('capture')
    grab.add_argument('source', choices=adapters.SOURCE_IDS)
    grab.add_argument('directory', type=Path)
    grab.add_argument('--limit', type=int, choices=range(1, DEFAULT_LIMIT + 1), default=DEFAULT_LIMIT)
    load = commands.add_parser('replay')
    load.add_argument('directory', type=Path)
    args = parser.parse_args()
    if args.command == 'capture':
        result = capture(args.source, args.directory, args.limit)
    else:
        result = replay(args.directory)
    print(json.dumps(result, sort_keys=True))


if __name__ == '__main__':
    main()
