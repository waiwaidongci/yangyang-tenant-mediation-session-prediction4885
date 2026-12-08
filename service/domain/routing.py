"""Stable routing for language-support openings.

Operations needs exactly one live route per publication edition and language
cell (``scope`` + publication ``epoch`` + ``segment``).  The first opening
request for a cell establishes the route from the current score ranking and
the route then stays pinned so repeated openings are not split into competing
choices.

The service owner still needs protection against a provider whose attendance
confirmations turn bad: when the pinned candidate carries a visible confirmed
negative outcome for this exact cell (or stops being admissible), the *same*
route row is advanced once to the best admissible alternative.  Every
transition is appended to ``stable_route_event``; the route table itself keeps
a single current assignment per cell.  Exposure receipts remain immutable and
keep their original publication epoch, so route revisions never rewrite
history.
"""
import json

from ..errors import ServiceError
from ..codec import payload_hash
from . import editions

# Feedback labels that mean the routed provider was confirmed deteriorated.
NEGATIVE_LABELS = ('not_confirmed', 'capacity_rejected')

REASON_ESTABLISHED = 'established'
REASON_STABLE = 'stable'
REASON_DETERIORATED = 'confirmed_deterioration'
REASON_UNAVAILABLE = 'candidate_unavailable'
REASON_NO_CANDIDATE = 'no_admissible_candidate'


def configure(db):
    db.execute('''CREATE TABLE IF NOT EXISTS stable_route(
        scope TEXT NOT NULL,
        epoch INTEGER NOT NULL REFERENCES transition(epoch),
        segment TEXT NOT NULL,
        item TEXT NOT NULL,
        revision INTEGER NOT NULL DEFAULT 1,
        reason TEXT NOT NULL,
        fingerprint TEXT NOT NULL,
        established_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        PRIMARY KEY(scope, epoch, segment)
    )''')
    db.execute('''CREATE TABLE IF NOT EXISTS stable_route_event(
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        scope TEXT NOT NULL,
        epoch INTEGER NOT NULL,
        segment TEXT NOT NULL,
        revision INTEGER NOT NULL,
        item TEXT NOT NULL,
        previous_item TEXT,
        reason TEXT NOT NULL,
        at INTEGER NOT NULL,
        receipt TEXT,
        detail TEXT NOT NULL DEFAULT '{}'
    )''')
    db.execute('CREATE INDEX IF NOT EXISTS route_event_cell '
               'ON stable_route_event(scope, epoch, segment, seq)')
    db.execute('CREATE INDEX IF NOT EXISTS route_cell_lookup '
               'ON stable_route(scope, epoch, segment)')
    # Read-only compatibility projections for operators and tooling that name
    # the aggregate differently; they expose the same single-row-per-cell state.
    db.execute('CREATE VIEW IF NOT EXISTS route_assignment AS '
               'SELECT scope, epoch, segment, item, revision, reason, '
               'established_at, updated_at FROM stable_route')
    db.execute('CREATE VIEW IF NOT EXISTS stable_routes AS '
               'SELECT scope, epoch, segment, item, revision, reason, '
               'established_at, updated_at FROM stable_route')


def route_key(scope, epoch, segment):
    return f'{scope}:{epoch}:{segment}'


def candidate_fingerprint(option):
    """Identity of a staged candidate's service range and delivery method.

    A candidate that changes its languages (range), mode (method), window,
    privacy or capacity is a different service identity and must not inherit
    another identity's evidence or route memory.
    """
    return payload_hash({
        'key': option['key'],
        'mode': option['mode'],
        'languages': list(option['languages']),
        'from': option['from'],
        'until': option['until'],
        'window_buffer': option['window_buffer'],
        'private': option['private'],
        'capacity': option['capacity'],
    })


def negative_confirmations(db, scope, epoch, segment, item, at):
    """Visible confirmed-negative outcomes for one route cell and candidate.

    Visibility follows the same received-time rule as the ranking evidence:
    only outcomes received by the request time count.  The segment predicate
    keeps one language's records from degrading another language's route even
    when both share a provider.
    """
    markers = ','.join('?' for _ in NEGATIVE_LABELS)
    row = db.execute(f'''
        SELECT count(*) FROM dispatch_receipt r
        JOIN outcome o ON o.receipt = r.receipt
        WHERE r.scope = ? AND r.epoch = ? AND r.segment = ? AND r.item = ?
          AND o.label IN ({markers})
          AND o.received <= ? AND r.at <= ?
    ''', (scope, epoch, segment, item, *NEGATIVE_LABELS, at, at)).fetchone()
    return row[0]


def _insert_event(db, row, revision, item, previous, reason, at, receipt, detail):
    db.execute('''INSERT INTO stable_route_event
        (scope, epoch, segment, revision, item, previous_item, reason, at, receipt, detail)
        VALUES (?,?,?,?,?,?,?,?,?,?)''',
        (row['scope'], row['epoch'], row['segment'], revision, item, previous,
         reason, at, receipt, detail))


def _payload(db, row):
    last = db.execute('''SELECT previous_item FROM stable_route_event
        WHERE scope=? AND epoch=? AND segment=? ORDER BY seq DESC LIMIT 1''',
        (row['scope'], row['epoch'], row['segment'])).fetchone()
    return {
        'route_key': route_key(row['scope'], row['epoch'], row['segment']),
        'route_id': route_key(row['scope'], row['epoch'], row['segment']),
        'scope': row['scope'],
        'epoch': row['epoch'],
        'segment': row['segment'],
        'language': row['segment'],
        'item': row['item'],
        'selected': row['item'],
        'revision': row['revision'],
        'switch_count': row['revision'] - 1,
        'reason': row['reason'],
        'switched': row['revision'] > 1,
        'previous_item': last['previous_item'] if last is not None else None,
        'fingerprint': row['fingerprint'],
        'established_at': row['established_at'],
        'updated_at': row['updated_at'],
        'stable': True,
    }


def _empty_payload(request, active, reason):
    return {'route_key': route_key(request['scope'], active['epoch'], request['input']['segment']),
            'route_id': route_key(request['scope'], active['epoch'], request['input']['segment']),
            'scope': request['scope'], 'epoch': active['epoch'],
            'segment': request['input']['segment'], 'language': request['input']['segment'],
            'item': None, 'selected': None, 'revision': 0, 'switch_count': 0,
            'reason': reason, 'switched': False, 'previous_item': None,
            'fingerprint': None, 'established_at': None, 'updated_at': None,
            'stable': False}


def resolve(db, request, active, ranked, *, receipt):
    """Resolve the stable route for one opening decision.

    Returns ``(selected_key, route_payload)`` and persists route establishment
    or a single controlled advance.  The payload is a deterministic projection
    of the route row and its event log so replaying the same receipt with the
    same state reproduces the stored decision exactly.
    """
    scope = request['scope']
    segment = request['input']['segment']
    epoch = active['epoch']
    at = request['at']
    ranked_keys = {row['key'] for row in ranked}

    row = db.execute('''SELECT * FROM stable_route
        WHERE scope=? AND epoch=? AND segment=?''', (scope, epoch, segment)).fetchone()

    if row is None:
        if not ranked:
            return None, _empty_payload(request, active, REASON_NO_CANDIDATE)
        chosen = ranked[0]['key']
        fingerprint = candidate_fingerprint(active['entries'][chosen])
        db.execute('''INSERT INTO stable_route
            (scope, epoch, segment, item, revision, reason, fingerprint,
             established_at, updated_at) VALUES (?,?,?,?,1,?,?,?,?)''',
            (scope, epoch, segment, chosen, REASON_ESTABLISHED, fingerprint, at, at))
        new_row = db.execute('''SELECT * FROM stable_route
            WHERE scope=? AND epoch=? AND segment=?''', (scope, epoch, segment)).fetchone()
        _insert_event(db, new_row, 1, chosen, None, REASON_ESTABLISHED, at, receipt, '{}')
        return chosen, _payload(db, new_row)

    pinned = row['item']

    # The pinned route choice is no longer admissible for this opening
    # (source degraded/disabled, range/mode/window/capacity no longer fit).
    if pinned not in ranked_keys:
        if not ranked:
            # Keep the route assignment; this request simply has no candidate.
            return None, _payload(db, row) | {'reason': REASON_NO_CANDIDATE, 'stable': False}
        target = ranked[0]['key']
        fingerprint = candidate_fingerprint(active['entries'][target])
        revision = row['revision'] + 1
        db.execute('''UPDATE stable_route SET item=?, revision=?, reason=?,
            fingerprint=?, updated_at=? WHERE scope=? AND epoch=? AND segment=?''',
            (target, revision, REASON_UNAVAILABLE, fingerprint, at, scope, epoch, segment))
        updated = db.execute('''SELECT * FROM stable_route
            WHERE scope=? AND epoch=? AND segment=?''', (scope, epoch, segment)).fetchone()
        _insert_event(db, updated, revision, target, pinned, REASON_UNAVAILABLE, at, receipt, '{}')
        return target, _payload(db, updated)

    bad = negative_confirmations(db, scope, epoch, segment, pinned, at)
    if bad > 0:
        alternatives = [entry['key'] for entry in ranked if entry['key'] != pinned]
        if alternatives:
            target = alternatives[0]  # ranked is score-ordered by the policy
            fingerprint = candidate_fingerprint(active['entries'][target])
            revision = row['revision'] + 1
            db.execute('''UPDATE stable_route SET item=?, revision=?, reason=?,
                fingerprint=?, updated_at=? WHERE scope=? AND epoch=? AND segment=?''',
                (target, revision, REASON_DETERIORATED, fingerprint, at, scope, epoch, segment))
            updated = db.execute('''SELECT * FROM stable_route
                WHERE scope=? AND epoch=? AND segment=?''', (scope, epoch, segment)).fetchone()
            _insert_event(db, updated, revision, target, pinned, REASON_DETERIORATED, at,
                          receipt, json.dumps({'negative_confirmations': bad,
                                               'labels': list(NEGATIVE_LABELS)},
                                              ensure_ascii=False, sort_keys=True,
                                              separators=(',', ':')))
            return target, _payload(db, updated)
        # Only the deteriorated provider remains admissible: never fabricate a
        # candidate, but the cell still receives the pinned choice.
        return pinned, _payload(db, row)

    # Healthy pin: stability wins over raw score reordering.
    return pinned, _payload(db, row)


def order_by_route(results, chosen):
    """Put the routed choice first while preserving policy score order elsewhere."""
    if chosen is None or not results:
        return results
    head = [row for row in results if row['key'] == chosen]
    rest = [row for row in results if row['key'] != chosen]
    return head + rest


# ---------------------------------------------------------------------------
# Operator read and batch entry points
# ---------------------------------------------------------------------------

def _route_dict(row):
    result = dict(row)
    result['language'] = result['segment']
    result['route_key'] = route_key(result['scope'], result['epoch'], result['segment'])
    return result


def list_routes(db, data):
    scope = editions.identifier(data['scope'], 'scope')
    active = editions.active(db, required=False)
    if data.get('epoch') is not None:
        epoch = editions.integer(data['epoch'], 'epoch', 1)
    else:
        if active is None or active.get('epoch') in (None, 0):
            raise ServiceError(409, 'no_active_edition', 'There is no active edition')
        epoch = active['epoch']
    sql = 'SELECT * FROM stable_route WHERE scope=? AND epoch=?'
    args = [scope, epoch]
    if data.get('language') is not None:
        segment = editions.identifier(data['language'], 'language')
        sql += ' AND segment=?'
        args.append(segment)
    sql += ' ORDER BY segment ASC'
    rows = db.execute(sql, args).fetchall()
    routes = [_route_dict(row) for row in rows]
    return {'scope': scope, 'epoch': epoch, 'count': len(routes), 'routes': routes}


def get_route(db, data):
    scope = editions.identifier(data['scope'], 'scope')
    segment = editions.identifier(data['language'] if 'language' in data else data['segment'],
                                  'language')
    active = editions.active(db, required=False)
    epoch = editions.integer(data['epoch'], 'epoch', 1) if data.get('epoch') is not None \
        else active['epoch']
    row = db.execute('''SELECT * FROM stable_route
        WHERE scope=? AND epoch=? AND segment=?''', (scope, epoch, segment)).fetchone()
    if row is None:
        raise ServiceError(404, 'unknown_route',
                           'No stable route exists for this edition and language')
    return {'route': _route_dict(row)}


def history(db, data):
    scope = editions.identifier(data['scope'], 'scope')
    segment = editions.identifier(data['language'] if 'language' in data else data['segment'],
                                 'language')
    limit = editions.integer(data.get('limit', 50), 'limit', 1, 100)
    active = editions.active(db, required=False)
    epoch = editions.integer(data['epoch'], 'epoch', 1) if data.get('epoch') is not None \
        else active['epoch']
    rows = db.execute('''SELECT seq, scope, epoch, segment, revision, item,
        previous_item, reason, at, receipt, detail
        FROM stable_route_event WHERE scope=? AND epoch=? AND segment=?
        ORDER BY seq ASC LIMIT ?''', (scope, epoch, segment, limit)).fetchall()
    events = []
    for row in rows:
        event = dict(row)
        try:
            event['detail'] = json.loads(event.get('detail') or '{}')
        except ValueError:
            pass
        events.append(event)
    return {'scope': scope, 'epoch': epoch, 'segment': segment,
            'count': len(events), 'events': events}


def read_batch(db, data):
    """Read receipts back in their original batch / issuance order."""
    batch = data.get('batch')
    receipts = data.get('receipts')
    if batch is not None:
        batch = editions.identifier(batch, 'batch')
        rows = db.execute('''SELECT seq, receipt, batch, scope, segment, epoch, at,
            item, request_hash, result FROM dispatch_receipt WHERE batch=?
            ORDER BY seq ASC''', (batch,)).fetchall()
        items = [_batch_receipt(row, json) for row in rows]
        return {'batch': batch, 'count': len(items), 'items': items}
    if isinstance(receipts, list) and receipts:
        ids = [editions.identifier(value, 'receipt') for value in receipts]
        found = {}
        for row in db.execute('''SELECT seq, receipt, batch, scope, segment, epoch, at,
                item, request_hash, result FROM dispatch_receipt
                WHERE receipt IN ({})'''.format(','.join('?' for _ in ids)), ids):
            found[row['receipt']] = _batch_receipt(row, json)
        items = [found[value] for value in ids if value in found]
        return {'batch': None, 'count': len(items), 'items': items,
                'missing': [value for value in ids if value not in found]}
    raise ValueError('Provide a batch identifier or a list of receipt identifiers')


def _batch_receipt(row, json_module):
    item = dict(row)
    item.pop('request_hash', None)
    try:
        item['result'] = json_module.loads(row['result'])
    except (ValueError, TypeError):
        item['result'] = None
    return item


def batch_run(db, data, policy):
    """Route a bounded batch of opening requests in one transaction."""
    from . import dispatch
    requests = data.get('requests')
    if not isinstance(requests, list) or not 1 <= len(requests) <= 500:
        raise ValueError('requests must contain 1–500 rank-language-support objects')
    batch = data.get('batch')
    if batch is not None:
        batch = editions.identifier(batch, 'batch')
    results = []
    for index, entry in enumerate(requests, 1):
        if not isinstance(entry, dict):
            raise ValueError('Each batch request must be an object')
        if batch is not None and entry.get('batch') is None:
            entry = {**entry, 'batch': batch}
        outcome = dispatch.run(db, entry, policy)
        results.append({'index': index, 'receipt': outcome['receipt'],
                        'selected': outcome['selected'], 'reused': bool(outcome.get('reused')),
                        'route': outcome.get('route')})
    return {'batch': batch, 'count': len(results), 'results': results}
