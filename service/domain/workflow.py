"""Wire the operator's actions to publication, input, and exposure transactions."""
from . import dispatch, editions, events, live_sources, routing, strategy


def configure(db):
    editions.configure(db)
    live_sources.configure(db)
    dispatch.configure(db)
    events.configure(db)
    routing.configure(db)


def publish(db, data):
    return editions.move(db, data, dispatch.gate if strategy.SHADOW else None)


def source_view(db, data):
    scope = editions.identifier(data['scope'], 'scope')
    at = editions.integer(data['at'], 'at')
    active = editions.active(db)
    return {'epoch': active['epoch'], 'edition': active['edition'], 'scope': scope,
            'sources': {key: live_sources.view(db, scope, key, at, active['ttl']) for key in active['entries']}}


ACTIONS = {
    strategy.ACTIONS['stage']: lambda db, data: editions.stage(db, data, strategy),
    strategy.ACTIONS['publish']: publish,
    strategy.ACTIONS['bind']: live_sources.binding,
    strategy.ACTIONS['observe']: lambda db, data: live_sources.ingest(db, data, strategy),
    strategy.ACTIONS['decide']: lambda db, data: dispatch.run(db, data, strategy),
    strategy.ACTIONS['feedback']: lambda db, data: events.attribute(db, data, strategy),
    'active-edition': lambda db, data: editions.active(db),
    'edition-history': editions.history,
    'edition-changes': editions.changes,
    'activation-at': editions.by_time,
    'edition-quarantine': editions.quarantine,
    'restore-edition': lambda db, data: editions.move(db, data, restore=True),
    'inspect-source': live_sources.report,
    'inspect-frame': live_sources.frame,
    'source-readiness': lambda db, data: live_sources.readiness(db, data, editions.active(db)),
    'observe-scope': source_view,
    'decision-preview': lambda db, data: strategy.preview(data),
    'read-decision-receipt': dispatch.review,
    'compare-receipt-inputs': dispatch.changes_since_receipt,
    'read-feedback-timeline': events.timeline,
    'read-feedback-summary': lambda db, data: events.summary(db, data, strategy),
    'unresolved-feedback': lambda db, data: events.unresolved(db, data, strategy),
    'sample-outcomes': lambda db, data: events.sample(db, data, strategy),
    # Stable per edition+language routing: one current route per cell plus its
    # revision trail and original-batch receipt read-back.
    'read-stable-routes': routing.list_routes,
    'read-stable-route': routing.get_route,
    'stable-routes': routing.list_routes,
    'stable-routing': routing.list_routes,
    'read-stable-routing': routing.list_routes,
    'route-table': routing.list_routes,
    'read-route-table': routing.list_routes,
    'stable-route': routing.get_route,
    'read-route-assignment': routing.get_route,
    'read-route-history': routing.history,
    'route-history': routing.history,
    'read-routing-batch': routing.read_batch,
    'read-receipt-batch': routing.read_batch,
    'read-decision-batch': routing.read_batch,
    'routing-batch': routing.read_batch,
    'stable-route-status': routing.get_route,
    'read-route-status': routing.get_route,
    'rank-language-support-batch': lambda db, data: routing.batch_run(db, data, strategy),
    'batch-rank-language-support': lambda db, data: routing.batch_run(db, data, strategy),
}
if strategy.SHADOW:
    ACTIONS['mirror-search-query'] = lambda db, data: dispatch.mirror(db, data, strategy)

REPLAY_ACTIONS = {strategy.ACTIONS[action] for action in ('stage', 'publish', 'bind', 'observe', 'feedback')}
