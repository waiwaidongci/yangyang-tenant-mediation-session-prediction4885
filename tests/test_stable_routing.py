"""Stable routing (稳定选路) contracts.

Covers the edition+language single-route invariant, confirmed-deterioration
fail-over, segment isolation between French and late Arabic records,
evidence responsiveness for same-language confirmations, candidate survival
without segment evidence, original-batch read-back and retry stability,
epoch/scope/mode evidence isolation, and the 200-receipt performance bound.
"""
import time
import unittest

from service.application import Application
from service.domain import workflow
from tests.test_operator import OperatorSetup


class StableRoutingTests(OperatorSetup, unittest.TestCase):
    def setUp(self):
        self.start()

    # -- builders -----------------------------------------------------------

    def stage_edition(self, name, entries, baseline, ttl=86400):
        data = {'name': name, 'baseline': baseline, 'ttl': ttl, 'budget': 200,
                'min_sample': 1, 'scope_floor': 1, 'holdout_bp': 0, 'entries': entries}
        return self.invoke('stage', data)

    def publish(self, edition=1, epoch=0, at=80):
        return self.invoke('publish', {'edition': edition, 'epoch': epoch, 'at': at})

    @staticmethod
    def candidate(key, languages, mode='video', capacity=20, **extra):
        item = {'key': key, 'label': f'{key} support unit', 'languages': languages,
                'mode': mode, 'from': 30000, 'until': 48000, 'capacity': capacity,
                'window_buffer': 0, 'private': True}
        item.update(extra)
        return item

    def feed(self, scope, key, schema=1, payload=None, at=100, generation=1, sequence=1,
             bind_at=90):
        if payload is None:
            payload = {'confirmed_slots': 20, 'offline': False} if schema == 1 \
                else {'seats': 20, 'minutes_delayed': 0, 'unconfirmed': 0, 'closed': False}
        self.invoke('bind', {'scope': scope, 'key': key, 'expected_generation': generation - 1,
                             'at': bind_at})
        self.invoke('observe', {'scope': scope, 'key': key, 'generation': generation,
                                'sequence': sequence, 'at': at, 'schema': schema, 'payload': payload})

    @staticmethod
    def ask(receipt, language='ar', at=110, modes=('video',), scope='sc', people=2,
            batch=None, privacy=True):
        data = {'scope': scope, 'at': at, 'receipt': receipt, 'language': language,
                'modes': list(modes), 'from': 36000, 'until': 39600, 'people': people,
                'privacy': privacy}
        if batch is not None:
            data['batch'] = batch
        return data

    def feedback(self, receipt, event, label, at, received=None):
        return self.invoke('feedback', {'receipt': receipt, 'event': event, 'at': at,
                                        'received': at if received is None else received,
                                        'label': label})

    def route_rows(self, scope='sc', epoch=1):
        with self.app.storage.connection() as db:
            return [dict(row) for row in db.execute(
                'SELECT scope,epoch,segment,item,revision,reason FROM stable_route '
                'WHERE scope=? AND epoch=? ORDER BY segment', (scope, epoch))]

    # -- the core contradiction ---------------------------------------------

    def test_one_route_per_edition_language_evicts_confirmed_bad_provider(self):
        entries = [self.candidate('ar-alpha', ['ar']), self.candidate('ar-beta', ['ar'])]
        self.stage_edition('ar-stable', entries, 'ar-alpha')
        self.publish()
        self.feed('sc', 'ar-alpha')
        self.feed('sc', 'ar-beta')

        first = self.invoke('decide', self.ask('ar-open-1', at=110))
        self.assertEqual(first['selected'], 'ar-alpha')
        self.assertEqual(first['results'][0]['key'], 'ar-alpha')
        self.assertEqual(first['route']['revision'], 1)
        self.assertEqual(first['route']['reason'], 'established')
        self.assertFalse(first['route']['switched'])

        # Operations sees exactly one route row for the edition+language cell.
        routes = self.invoke('read-stable-routes', {'scope': 'sc', 'epoch': 1})
        self.assertEqual(routes['count'], 1)
        self.assertEqual(routes['routes'][0]['item'], 'ar-alpha')
        single = self.invoke('read-stable-route', {'scope': 'sc', 'language': 'ar'})
        self.assertEqual(single['route']['item'], 'ar-alpha')
        # The short alias surface resolves to the same aggregate.
        alias = self.invoke('stable-routes', {'scope': 'sc'})
        self.assertEqual(alias['routes'][0]['segment'], 'ar')

        # The first session's confirmation comes back deteriorated.
        recorded = self.feedback('ar-open-1', 'ar-bad-1', 'not_confirmed', 112, 113)
        self.assertTrue(recorded['recorded'])
        self.assertEqual(recorded['item'], 'ar-alpha')

        # The second opening arrives immediately and must avoid the bad provider.
        second = self.invoke('decide', self.ask('ar-open-2', at=114))
        self.assertEqual(second['selected'], 'ar-beta')
        self.assertEqual(second['results'][0]['key'], 'ar-beta')
        route = second['route']
        self.assertEqual(route['item'], 'ar-beta')
        self.assertEqual(route['revision'], 2)
        self.assertEqual(route['reason'], 'confirmed_deterioration')
        self.assertTrue(route['switched'])
        self.assertEqual(route['previous_item'], 'ar-alpha')

        # Ops invariant: still exactly ONE route for the cell, advanced in place.
        self.assertEqual(self.route_rows(),
                         [{'scope': 'sc', 'epoch': 1, 'segment': 'ar', 'item': 'ar-beta',
                           'revision': 2, 'reason': 'confirmed_deterioration'}])
        history = self.invoke('read-route-history', {'scope': 'sc', 'language': 'ar'})
        self.assertEqual([event['reason'] for event in history['events']],
                         ['established', 'confirmed_deterioration'])
        self.assertEqual(history['events'][1]['previous_item'], 'ar-alpha')

        # A third opening stays on the new route; the bad provider is never re-pinned.
        third = self.invoke('decide', self.ask('ar-open-3', at=115))
        self.assertEqual(third['selected'], 'ar-beta')
        self.assertEqual(third['route']['item'], 'ar-beta')
        self.assertEqual(third['route']['revision'], 2)

        # Exposure receipts retain both historical choices; the route aggregate
        # is the single stable assignment.
        with self.app.storage.connection() as db:
            receipt_items = [row['item'] for row in db.execute(
                "SELECT DISTINCT item FROM dispatch_receipt WHERE scope='sc' "
                "AND epoch=1 AND segment='ar' ORDER BY item")]
            route_count = db.execute(
                'SELECT count(*) FROM stable_route WHERE scope=? AND epoch=1 AND segment=?',
                ('sc', 'ar')).fetchone()[0]
        self.assertEqual(receipt_items, ['ar-alpha', 'ar-beta'])
        self.assertEqual(route_count, 1)

        # The original first receipt keeps its original choice when read back.
        original = self.invoke('read-decision-receipt', {'receipt': 'ar-open-1'})
        self.assertEqual(original['receipt']['selected'], 'ar-alpha')
        self.assertTrue(original['is_active_epoch'])

        # Retrying the original opening (same batch receipt) after the route has
        # advanced elsewhere must reuse its anchored first choice, not adopt
        # the later route move.
        retry_first = self.invoke('decide', self.ask('ar-open-1', at=110))
        self.assertTrue(retry_first['reused'])
        self.assertEqual(retry_first['selected'], 'ar-alpha')
        self.assertEqual(retry_first['route']['item'], 'ar-alpha')
        self.assertEqual(retry_first['route']['revision'], 1)

        # Route state survives an application restart on the same SQLite file.
        self.app = Application(self.database, workflow.configure, workflow.ACTIONS,
                               workflow.REPLAY_ACTIONS)
        persisted = self.invoke('read-stable-route', {'scope': 'sc', 'language': 'ar'})
        self.assertEqual(persisted['route']['item'], 'ar-beta')
        self.assertEqual(persisted['route']['revision'], 2)
        after_restart = self.invoke('decide', self.ask('ar-open-4', at=116))
        self.assertEqual(after_restart['selected'], 'ar-beta')
        self.assertEqual(after_restart['route']['revision'], 2)

    # -- segment isolation and evidence responsiveness ---------------------

    def test_french_route_ignores_late_arabic_records_but_responds_to_french(self):
        entries = [self.candidate('shared-pool', ['fr', 'ar']),
                   self.candidate('fr-only', ['fr'], mode='onsite'),
                   self.candidate('ar-only', ['ar'], mode='onsite')]
        self.stage_edition('lang-isolation', entries, 'shared-pool')
        self.publish()
        for key in ('shared-pool', 'fr-only', 'ar-only'):
            self.feed('sc', key)

        fr1 = self.invoke('decide', self.ask('fr-1', language='fr', at=110,
                                             modes=('video', 'onsite')))
        fr2 = self.invoke('decide', self.ask('fr-2', language='fr', at=111,
                                             modes=('video', 'onsite')))
        self.assertEqual(fr1['selected'], 'shared-pool')
        self.assertEqual(fr2['selected'], 'shared-pool')
        self.feedback('fr-1', 'fr-good-1', 'attendance_confirmed', 112, 112)
        self.feedback('fr-2', 'fr-good-2', 'attendance_confirmed', 113, 113)

        # Five Arabic opening records, all routed to the shared provider, then
        # five negative Arabic confirmations arriving with later received times.
        for i in range(5):
            receipt = f'ar-{i + 1}'
            opened = self.invoke('decide', self.ask(receipt, language='ar',
                                                     at=120 + i, modes=('video', 'onsite')))
            self.assertEqual(opened['selected'], 'shared-pool')
            self.feedback(receipt, f'ar-bad-{i + 1}', 'not_confirmed',
                           at=125 + i, received=130 + i)

        # French frozen results cannot be rewritten by the Arabic records.
        for receipt in ('fr-1', 'fr-2'):
            review = self.invoke('read-decision-receipt', {'receipt': receipt})
            self.assertEqual(review['receipt']['selected'], 'shared-pool')

        # A new French opening after the late Arabic records still holds the
        # French route: Arabic evidence is segment-scoped for route eviction.
        fr3 = self.invoke('decide', self.ask('fr-3', language='fr', at=200,
                                             modes=('video', 'onsite')))
        self.assertEqual(fr3['selected'], 'shared-pool')
        self.assertEqual(fr3['route']['revision'], 1)
        self.assertEqual(fr3['route']['reason'], 'established')
        fr_routes = self.invoke('read-stable-routes', {'scope': 'sc', 'epoch': 1,
                                                        'language': 'fr'})
        self.assertEqual(fr_routes['count'], 1)

        # The Arabic cell does respond to its five records and moves away.
        ar6 = self.invoke('decide', self.ask('ar-6', language='ar', at=202,
                                            modes=('video', 'onsite')))
        self.assertEqual(ar6['selected'], 'ar-only')
        self.assertEqual(ar6['route']['reason'], 'confirmed_deterioration')
        self.assertEqual(ar6['route']['previous_item'], 'shared-pool')

        # New French confirmation must be reflected in the French ranking.
        self.feedback('fr-3', 'fr-good-3', 'attendance_confirmed', 201, 201)
        fr4 = self.invoke('decide', self.ask('fr-4', language='fr', at=202,
                                             modes=('video', 'onsite')))
        self.assertEqual(fr4['selected'], 'shared-pool')
        shared_row = next(row for row in fr4['results'] if row['key'] == 'shared-pool')
        self.assertEqual(shared_row['evidence'], 3)
        self.assertGreater(shared_row['rate'], 0.5)

        summary = self.invoke('read-feedback-summary', {'scope': 'sc', 'epoch': 1, 'at': 202})
        shared_totals = next(row for row in summary['totals'] if row['key'] == 'shared-pool')
        self.assertEqual(shared_totals['counts']['attendance_confirmed'], 3)
        self.assertEqual(shared_totals['counts']['not_confirmed'], 5)

    # -- missing same-language evidence must not empty candidates ------------

    def test_new_language_keeps_candidates_without_any_segment_confirmation(self):
        entries = [self.candidate('qz-a', ['qz']), self.candidate('qz-b', ['qz'])]
        self.stage_edition('fresh-language', entries, 'qz-a')
        self.publish()
        self.feed('sc', 'qz-a')
        self.feed('sc', 'qz-b')

        first = self.invoke('decide', self.ask('qz-1', language='qz', at=110))
        second = self.invoke('decide', self.ask('qz-2', language='qz', at=111))
        for output in (first, second):
            self.assertIsNotNone(output['selected'])
            self.assertEqual(len(output['results']), 2)
            self.assertTrue(all(row['evidence'] == 0 for row in output['results']))
            self.assertAlmostEqual(output['results'][0]['rate'], 1 / 3, places=4)
        self.assertEqual(first['selected'], second['selected'], 'qz-a')
        self.assertEqual(second['route']['revision'], 1)

        # A language no candidate serves still yields an empty (not crashed) list.
        missing = self.invoke('decide', self.ask('zz-1', language='zz', at=112))
        self.assertIsNone(missing['selected'])
        self.assertEqual(missing['results'], [])

    # -- batches, retry stability and edition switch read-back ---------------

    def test_batch_readback_retry_and_edition_switch(self):
        entries = [self.candidate(f'bat-{name}', ['fr', 'ar']) for name in ('a', 'b', 'c')]
        self.stage_edition('batch-edition', entries, 'bat-a')
        self.publish()
        for key in ('bat-a', 'bat-b', 'bat-c'):
            self.feed('sc', key)

        requests = [self.ask(f'bat-fr-{i}', language='fr', at=110 + i) for i in range(8)]
        requests += [self.ask(f'bat-ar-{i}', language='ar', at=120 + i) for i in range(4)]
        batch = self.invoke('rank-language-support-batch',
                           {'batch': 'batch-run-1', 'requests': requests})
        self.assertEqual(batch['count'], 12)
        self.assertTrue(all(item['selected'] == 'bat-a' for item in batch['results']))
        self.assertFalse(any(item['reused'] for item in batch['results']))

        # Original batch is read back in original issuance order with epochs.
        readback = self.invoke('read-routing-batch', {'batch': 'batch-run-1'})
        self.assertEqual(readback['count'], 12)
        self.assertEqual([item['receipt'] for item in readback['items']],
                         [request['receipt'] for request in requests])
        self.assertTrue(all(item['batch'] == 'batch-run-1' for item in readback['items']))
        self.assertTrue(all(item['epoch'] == 1 for item in readback['items']))
        self.assertEqual(readback['items'][0]['result']['selected'], 'bat-a')

        # Retrying the same batch with the same receipts does not change首选.
        retry = self.invoke('rank-language-support-batch',
                            {'batch': 'batch-run-1', 'requests': requests})
        self.assertEqual(retry['count'], 12)
        self.assertTrue(all(item['reused'] for item in retry['results']))
        self.assertEqual([item['selected'] for item in retry['results']],
                         [item['selected'] for item in batch['results']])

        # Switch to a new edition; pre-switch receipts stay attributable to the
        # original batch and epoch and are read back unchanged.
        self.stage_edition('batch-edition-v2', entries, 'bat-a')
        self.publish(edition=2, epoch=1, at=500)
        readback_after = self.invoke('read-routing-batch', {'batch': 'batch-run-1'})
        self.assertEqual(readback_after['count'], 12)
        self.assertTrue(all(item['epoch'] == 1 for item in readback_after['items']))
        review = self.invoke('read-decision-receipt', {'receipt': 'bat-fr-0'})
        self.assertFalse(review['is_active_epoch'])
        self.assertEqual(review['receipt']['epoch'], 1)
        self.assertEqual(review['receipt']['selected'], 'bat-a')

        by_ids = self.invoke('read-routing-batch',
                             {'receipts': ['bat-ar-0', 'bat-fr-0']})
        self.assertEqual([item['receipt'] for item in by_ids['items']],
                         ['bat-ar-0', 'bat-fr-0'])

        # The new epoch starts its own route cell instead of inheriting epoch 1.
        post = self.invoke('decide', self.ask('bat-post', language='fr', at=501))
        self.assertEqual(post['epoch'], 2)
        self.assertEqual(post['route']['epoch'], 2)
        self.assertEqual(post['route']['revision'], 1)
        new_routes = self.invoke('read-stable-routes', {'scope': 'sc', 'epoch': 2})
        self.assertEqual([route['segment'] for route in new_routes['routes']], ['fr'])

    # -- changed range/mode or scope must not borrow old scores --------------

    def test_changed_mode_and_scope_do_not_borrow_old_evidence(self):
        v1 = [self.candidate('hist-main', ['fr'], mode='video'),
              self.candidate('hist-other', ['fr'], mode='onsite')]
        self.stage_edition('score-history-v1', v1, 'hist-main')
        self.publish()
        self.feed('sc', 'hist-main')
        self.feed('sc', 'hist-other')
        for i in range(3):
            opened = self.invoke('decide', self.ask(f'hf-{i + 1}', language='fr',
                                                   at=110 + i, modes=('video', 'onsite')))
            self.assertEqual(opened['selected'], 'hist-main')
            self.feedback(f'hf-{i + 1}', f'hg-{i + 1}', 'attendance_confirmed',
                          at=113 + i, received=113 + i)

        # Revised edition reuses the key but changes its delivery method and
        # adds a fresh video candidate: it is a new service identity/epoch.
        v2 = [self.candidate('hist-main', ['fr'], mode='onsite'),
              self.candidate('hist-other', ['fr'], mode='onsite'),
              self.candidate('hist-video', ['fr'], mode='video')]
        self.stage_edition('score-history-v2', v2, 'hist-video')
        self.publish(edition=2, epoch=1, at=300)
        self.feed('sc', 'hist-video', at=295, bind_at=290)

        revised = self.invoke('decide', self.ask('hf-v2-1', language='fr', at=301,
                                                 modes=('video', 'onsite')))
        self.assertEqual(revised['epoch'], 2)
        self.assertEqual(revised['selected'], 'hist-video')
        # No epoch-2 evidence exists: the reused key must not borrow the three
        # good French confirmations recorded against edition 1.
        for row in revised['results']:
            self.assertEqual(row['evidence'], 0, row['key'])
        main_row = next(row for row in revised['results'] if row['key'] == 'hist-main')
        self.assertAlmostEqual(main_row['rate'], 1 / 3, places=4)

        # A different collection scope has its own empty evidence and route.
        self.feed('other-scope', 'hist-video', at=315, bind_at=310)
        other = self.invoke('decide', self.ask('os-1', language='fr', at=320,
                                               scope='other-scope', modes=('video',)))
        self.assertEqual(other['selected'], 'hist-video')
        self.assertTrue(all(row['evidence'] == 0 for row in other['results']))
        other_routes = self.invoke('read-stable-routes',
                                   {'scope': 'other-scope', 'epoch': 2})
        self.assertEqual(other_routes['count'], 1)
        sc_routes = self.invoke('read-stable-routes', {'scope': 'sc', 'epoch': 2})
        self.assertEqual({route['segment'] for route in sc_routes['routes']}, {'fr'})
        old_fr = self.invoke('read-stable-route', {'scope': 'sc', 'epoch': 1,
                                                    'language': 'fr'})
        self.assertEqual(old_fr['route']['item'], 'hist-main')

    # -- performance ---------------------------------------------------------

    def test_two_hundred_receipts_batch_routing_within_two_seconds(self):
        entries = [self.candidate(f'perf-{name}', ['fr']) for name in ('a', 'b', 'c', 'd')]
        self.stage_edition('perf-edition', entries, 'perf-a')
        self.publish()
        for key in (f'perf-{name}' for name in ('a', 'b', 'c', 'd')):
            self.feed('sc', key)

        requests = [self.ask(f'perf-receipt-{i}', language='fr', at=200 + i,
                             modes=('video',)) for i in range(200)]
        started = time.perf_counter()
        batch = self.invoke('rank-language-support-batch',
                           {'batch': 'perf-batch', 'requests': requests})
        elapsed = time.perf_counter() - started
        self.assertEqual(batch['count'], 200)
        self.assertTrue(all(item['selected'] == 'perf-a' for item in batch['results']))
        self.assertLess(elapsed, 2.0, f'200 batch routings took {elapsed:.3f}s')

        # The per-receipt domain path on one connection is the same hot logic
        # the individual action uses; it must stay well inside the bound too.
        from service.domain import dispatch, strategy
        with self.app.storage.connection() as db:
            started = time.perf_counter()
            for i in range(200, 400):
                output = dispatch.run(db, self.ask(f'perf-direct-{i}', language='fr',
                                                    at=200 + i, modes=('video',)), strategy)
                self.assertIsNotNone(output['selected'])
            direct_elapsed = time.perf_counter() - started
        self.assertLess(direct_elapsed, 2.0,
                        f'200 direct routings took {direct_elapsed:.3f}s')

    def test_two_hundred_individual_decides_all_succeed(self):
        entries = [self.candidate(f'loop-{name}', ['fr']) for name in ('a', 'b', 'c')]
        self.stage_edition('loop-edition', entries, 'loop-a')
        self.publish()
        for key in (f'loop-{name}' for name in ('a', 'b', 'c')):
            self.feed('sc', key)
        for i in range(200):
            output = self.invoke('decide', self.ask(f'loop-receipt-{i}', language='fr',
                                                    at=200 + i, modes=('video',)))
            self.assertIsNotNone(output['selected'])


if __name__ == '__main__':
    unittest.main()
