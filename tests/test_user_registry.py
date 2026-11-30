import asyncio
import hashlib
import io
import json
import os
import unittest
from contextlib import closing
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch
from zipfile import ZipFile

import psycopg2
from telegram.error import BadRequest, Forbidden, NetworkError, RetryAfter

import database_backup
import user_registry
import test_operations_release as fixtures
from test_operations_release import store


def private(uid, *, username=None, name='User Uji', data=None, text='/start', chat_id=None, bot=False):
    actor = NS(id=uid, username=username, full_name=name, is_bot=bot)
    chat = NS(id=chat_id if chat_id is not None else uid, type='private')
    return NS(effective_user=actor, effective_chat=chat,
              message=NS(text=text, reply_text=AsyncMock()) if data is None else None,
              callback_query=NS(id=f'{uid}:{data}', data=data, message=NS(message_id=1), answer=AsyncMock())
              if data is not None else None)


@unittest.skipUnless(os.getenv('TEST_DATABASE_URL'), 'Requires isolated PostgreSQL')
class UserRegistryTests(unittest.IsolatedAsyncioTestCase):
    setUp = fixtures.OperationTests.setUp
    tearDown = fixtures.OperationTests.tearDown
    migrate = staticmethod(fixtures.OperationTests.migrate)
    new_database = fixtures.OperationTests.new_database
    execute = fixtures.OperationTests.execute
    seed = fixtures.OperationTests.seed

    def rows(self):
        return {r['user_id']: dict(r) for r in self.execute('SELECT * FROM user_registry')}

    def save(self, uid, *, at=None, enabled=None):
        return store._registry_save_sync(uid, (None, f'User {uid}'), at or store.now_utc(), enabled)

    async def test_processor_records_start_deeplink_and_callback_during_maintenance(self):
        processor = store.PerChatUpdateProcessor(8)
        downstream = AsyncMock()
        queue = store.CallbackTimingQueue()

        async def dispatch(update):
            await queue.put(update)
            self.assertIn(update.effective_user.id, self.rows())
            await processor.do_process_update(queue.get_nowait(), downstream())
        with patch.multiple(store, _registry_cache=store.OrderedDict(),
                            _settings_cache={}, _settings_cache_versions={}, _settings_cache_locks={}):
            await store.set_setting('maintenance', '1')
            first = private(43, username='first')
            await dispatch(first)
            first.message.reply_text.assert_awaited_once_with(store._MAINTENANCE_MESSAGE, parse_mode=None)
            old = self.rows()[43]
            self.assertEqual(old['username'], 'first')

            update = private(43, data='buy', name='Changed name')
            await dispatch(update)
            update.callback_query.answer.assert_awaited_once_with(
                text=store._MAINTENANCE_TOAST, show_alert=False, cache_time=0)
            fresh = self.rows()[43]
            self.assertIsNone(fresh['username'])
            self.assertEqual(fresh['display_name'], 'Changed name')
            self.assertEqual(fresh['first_seen'], old['first_seen'])
            self.assertGreaterEqual(fresh['last_seen'], old['last_seen'])

            await dispatch(private(44, text='/start claim_free'))
            self.assertIn(44, self.rows())
            downstream.assert_not_awaited()

    async def test_hot_concurrency_and_private_scope(self):
        with patch.object(store, '_registry_cache', store.OrderedDict()), \
             patch.object(store, '_registry_save_sync', wraps=store._registry_save_sync) as save:
            updates = [private(61, data='buy') for _ in range(20)]
            group = private(62, data='buy', chat_id=-33)
            group.effective_chat.type = 'group'
            await asyncio.gather(*(store._record_private_registry_update(item) for item in [
                *updates, private(62, bot=True), group, private(63, chat_id=100),
                NS(my_chat_member=NS(), effective_chat=group.effective_chat, effective_user=group.effective_user),
            ]))
            self.assertEqual(save.call_count, 1)
            self.assertEqual(set(self.rows()), {61})
            store._registry_cache.clear()
            await store._record_private_registry_update(private(61))
            self.assertEqual(set(self.rows()), {61})
            self.assertEqual(save.call_count, 2)

    async def test_migration_seeds_proven_sources_without_registering_group_members(self):
        self.seed()
        self.execute("""
            INSERT INTO broadcast_jobs(admin_id,nonce,body,status) VALUES (1,'hist','body','completed');
            INSERT INTO broadcast_recipients(job_id,user_id,status) VALUES
                (1,20,'sent'),(1,23,'sent'),(1,24,'failed'),(1,-10023,'sent');
            INSERT INTO claim_free_claims(user_id,claimed_at) VALUES (20,NOW()),(22,NOW());
            INSERT INTO claim_free_backup_requests(chat_id,user_id,event_at,requested) VALUES (-10011,25,NOW(),TRUE);
            INSERT INTO testimonials(user_id,order_id,status) VALUES
                (20,'HFB-20-20261130050000-TEST','approved'),(26,'unlinked','approved');
            INSERT INTO banned_users(user_id,banned_at) VALUES (27,'fixture');
            DELETE FROM settings WHERE key='user_registry_history_seeded';
        """)
        self.migrate()
        self.assertEqual(set(self.rows()), {20, 22, 23, 24})
        self.assertFalse(self.rows()[20]['username'])
        self.assertEqual(self.rows()[20]['display_name'], 'Buyer Uji')
        self.save(23, enabled=False)
        self.migrate()
        self.assertEqual(set(self.rows()), {20, 22, 23, 24})
        self.assertFalse(self.rows()[23]['broadcast_enabled'])

    async def test_audience_stats_and_snapshot_filters(self):
        self.seed()
        self.execute("""
            UPDATE orders SET status='completed' WHERE user_id=20;
            INSERT INTO orders(user_id,paket_id,order_id,status,payment_verified_at) VALUES
                (21,'test','already-ordered','expired',NULL),
                (22,'test','late-settlement','cancelled',NOW()),
                (20,'test','duplicate-uid','expired',NULL);
            INSERT INTO banned_users(user_id,banned_at) VALUES (25,'fixture');
        """)
        for uid in range(20, 27):
            self.save(uid, enabled=uid not in (25, 26))
        before = store.now_utc()
        with store.db_session_safe() as conn, conn.cursor() as cursor:
            user_registry.permanent_failure(cursor, 24, before)
        self.assertEqual(store._registry_stats_sync(), dict(total=7, paid=2, ordered=3,
            unpaid=5, no_order=4, unreachable=1, opted_out=2, banned=1, eligible=4))
        expected = {'all': ({20,21,22,23}, 7), 'paid': ({20,22}, 2), 'ordered': ({20,21,22}, 3),
                    'unpaid': ({21,23}, 5), 'chats': ({-10014}, None)}
        for mode, (ids,total) in expected.items():
            if total is not None:
                self.assertEqual(store._registry_stats_sync(mode), {'total':total, 'eligible':len(ids)})
            payload = {'audience':mode}
            if mode == 'chats':
                payload['destinations'] = [{'id':-10014, 'title':'Fixture group'}]
            job_id, created = store._blast_create_sync(1, 'Dummy', mode, payload)
            self.assertTrue(created)
            self.assertEqual({row['user_id'] for row in self.execute(
                'SELECT user_id FROM broadcast_recipients WHERE job_id=%s', (job_id,))}, ids)
            self.assertEqual(store._blast_create_sync(1, 'Repeat', mode, payload), (job_id,False))
            store._blast_control_sync(job_id, 'cancel')

    async def test_preview_defaults_to_all_and_explains_exclusions(self):
        for uid in (60,61,62):
            self.save(uid, enabled=(uid != 62))
        update = private(60)
        update.effective_message = update.message
        context = NS(user_data={}, bot=NS())
        with patch.multiple(store, _blast_schema_ready=True,
                            _blast_admin_allowed=AsyncMock(return_value=True),
                            send_blast_payload=AsyncMock(return_value=NS(entities=[]))):
            await store._blast_preview(update,context,'Fixture')
            self.assertEqual(context.user_data['blast_state']['payload']['audience'],'all')
            preview = update.message.reply_text.await_args.args[0]
            for expected in ('Seluruh Pengguna Bot', 'memenuhi syarat: 2', 'dikecualikan: 1',
                             'Tujuan channel / grup: 0'):
                self.assertIn(expected,preview)

    async def test_optout_resume_and_reachability_conflict(self):
        uid = 50
        first = private(uid, text='/stop_broadcast')
        with patch.multiple(store, _registry_cache=store.OrderedDict(), _settings_cache={},
                            _settings_cache_versions={}, _settings_cache_locks={}):
            await store.set_setting('maintenance','1')
            self.assertFalse(await store._intercept_maintenance(first))
            await store.cmd_broadcast_preference(first, NS())
            self.assertFalse(self.rows()[uid]['broadcast_enabled'])
            now = store.now_utc()
            with store.db_session_safe() as conn, conn.cursor() as cursor:
                user_registry.permanent_failure(cursor, uid, now)
            self.assertEqual(self.rows()[uid]['reachability'], 'unreachable')
            await store._record_private_registry_update(private(uid,data='buy',name='Returned'))
            self.assertEqual(self.rows()[uid]['reachability'], 'reachable')
            self.assertFalse(self.rows()[uid]['broadcast_enabled'])
            with store.db_session_safe() as conn, conn.cursor() as cursor:
                user_registry.permanent_failure(cursor, uid, now)
            self.assertEqual(self.rows()[uid]['reachability'], 'reachable')
            await store.cmd_broadcast_preference(private(uid, text='/resume_broadcast'), NS())
            self.assertTrue(self.rows()[uid]['broadcast_enabled'])

    async def test_worker_skips_late_optout_and_records_only_definitive_failures(self):
        for uid in range(30, 35):
            self.save(uid)
        job_id, _ = store._blast_create_sync(1, 'Test', 'late-optout', {'audience':'all'})
        self.save(30, enabled=False)
        self.assertTrue(store._blast_acquire_sync(job_id,'lease'))
        state = {'stop':False}
        completed = []
        faults = {
            31: Forbidden('Bot was blocked by the user'),
            32: BadRequest('Chat not found'),
            33: NetworkError('connection reset'),
            34: Forbidden('Not enough rights to send messages'),
        }

        async def send(bot, uid, *args, **kwargs):
            completed.append(uid)
            if uid == 34:
                state['stop'] = True
            raise faults[uid]

        with patch.object(store,'send_blast_payload',side_effect=send):
            await store._blast_worker_inner(NS(rate_limiter=None),job_id,'lease','Test',state,
                                           NS(wait=AsyncMock(return_value=True)))
        self.assertEqual(completed,[31,32,33,34])
        self.assertEqual(store._blast_snapshot_sync(job_id)['counts'], {'skipped':4,'uncertain':1})
        self.assertEqual({uid for uid,row in self.rows().items() if row['reachability']=='unreachable'}, {31,32})

    async def test_retry_after_requeues_without_marking_user_unreachable(self):
        self.save(31)
        job_id, _ = store._blast_create_sync(1, 'Test', 'retry-after', {'audience':'all'})
        self.assertTrue(store._blast_acquire_sync(job_id,'lease'))
        pacer = NS(wait=AsyncMock(side_effect=[True, False]), blocked_until=0)
        with patch.object(store, 'send_blast_payload', AsyncMock(side_effect=RetryAfter(2))) as send:
            await store._blast_worker_inner(NS(rate_limiter=None),job_id,'lease','Test',{'stop':False},pacer)
        send.assert_awaited_once()
        self.assertEqual(store._blast_snapshot_sync(job_id)['counts'], {'pending':1})
        self.assertIsNone(store._blast_claim_sync(job_id, 'lease'))
        self.assertEqual(self.rows()[31]['reachability'], 'reachable')

    async def test_restart_recovery_pause_resume_stop_and_no_duplicate_claim(self):
        for uid in (41,42,43):
            self.save(uid)
        job_id, _ = store._blast_create_sync(1,'Test','recovery',{'audience':'all'})
        self.assertTrue(store._blast_acquire_sync(job_id,'old'))
        self.assertEqual(store._blast_claim_sync(job_id,'old')['user_id'], 41)
        store._blast_control_sync(job_id, 'pause')
        self.assertIsNone(store._blast_claim_sync(job_id,'old'))
        self.execute("UPDATE broadcast_jobs SET lease_until=NOW()-INTERVAL '1 second' WHERE id=%s",(job_id,))
        self.assertEqual(store._blast_snapshot_sync(job_id)['counts'], {'pending':2,'uncertain':1})
        self.assertTrue(store._blast_acquire_sync(job_id,'new'))
        claims = await asyncio.gather(*(store.run_db_admin(store._blast_claim_sync,job_id,'new') for _ in range(3)))
        self.assertCountEqual([r['user_id'] for r in claims if r], [42,43])
        store._blast_result_sync(job_id,'new',42,'sent',message_id=1)
        store._blast_control_sync(job_id,'cancel')
        self.assertIsNone(store._blast_claim_sync(job_id,'new'))
        store._blast_release_sync(job_id,'new')
        snapshot=store._blast_snapshot_sync(job_id)
        self.assertEqual(snapshot['status'],'cancelled')
        self.assertEqual(snapshot['counts'],{'sent':1,'uncertain':2})

    async def test_existing_v4_archive_restores_and_v5_preserves_preferences(self):
        self.seed()
        self.save(47, enabled=False)
        archive, _ = database_backup.build_archive(store._read_backup_snapshot_sync())
        v5 = database_backup.read_archive(io.BytesIO(archive.getvalue()))
        self.assertEqual(v5['version'], '5.0')
        self.assertFalse(v5['user_registry'][0]['broadcast_enabled'])
        legacy_zip = io.BytesIO()
        with ZipFile(io.BytesIO(archive.getvalue())) as original, ZipFile(legacy_zip, 'w') as legacy:
            payload=json.loads(original.read('backup.json'))
            manifest=json.loads(original.read('manifest.json'))
            payload.pop('user_registry')
            payload['schema'].pop('user_registry')
            manifest['counts'].pop('user_registry')
            payload['settings'] = [row for row in payload['settings'] if row['key'] != user_registry.MIGRATION_KEY]
            manifest['counts']['settings'] = len(payload['settings'])
            payload['version'] = manifest['version'] = '4.0'
            data=json.dumps(payload).encode()
            manifest['sha256']['backup.json'] = hashlib.sha256(data).hexdigest()
            legacy.writestr('backup.json',data)
            legacy.writestr('manifest.json',json.dumps(manifest))
            for member in database_backup.CSV_TABLES:
                name=f'{member}.csv'
                legacy.writestr(name,original.read(name))
        v4 = database_backup.read_archive(legacy_zip)
        self.assertEqual(v4['version'],'4.0')
        for payload in (v4,v5):
            dsn = self.new_database('restore')
            original = store._pool
            try:
                with patch.object(store, 'DATABASE_URL', dsn):
                    store.init_pool()
                    self.migrate()
                    with closing(psycopg2.connect(dsn)) as conn:
                        database_backup.restore(conn, payload)
                    rows = self.rows()
                    if payload['version']=='4.0':
                        self.assertEqual(set(rows),{20})
                    else:
                        self.assertEqual(set(rows),{47})
                        self.assertFalse(rows[47]['broadcast_enabled'])
            finally:
                store._pool.closeall()
                store._pool = original

    async def test_legacy_v3_json_merge_backfills_orders_without_replacing_preferences(self):
        self.seed()
        self.save(20, enabled=False)
        payload = {'version':'3.0','orders':[
            {'user_id':46,'user_name':'Buyer Arsip', 'paket_id':'test',
             'order_id':'legacy-v3-fixture', 'status':'completed', 'harga_dibayar':5000},
        ]}
        result = await store.run_db_admin(store._import_json_data_sync, payload)
        self.assertEqual(result[2:4], (1, 0))
        self.assertEqual(set(self.rows()), {20,46})
        self.assertFalse(self.rows()[20]['broadcast_enabled'])

    async def test_private_evidence_import_is_idempotent_and_rejects_synthetic_formats(self):
        rows = user_registry.historical_evidence([{'user_id':61,'first_seen':None,'last_seen':None}])
        with store.db_session_safe() as conn, conn.cursor() as cursor:
            user_registry.import_evidence(cursor, rows)
            self.save(61,enabled=False)
            user_registry.import_evidence(cursor, rows)
        self.assertEqual(set(self.rows()),{61})
        self.assertFalse(self.rows()[61]['broadcast_enabled'])
        with self.assertRaises(ValueError):
            user_registry.historical_evidence([{'user_id':-10011,'first_seen':None,'last_seen':None}])


class BroadcastFailureTests(unittest.TestCase):
    def test_permanent_failure_requires_known_telegram_reason(self):
        self.assertTrue(store._is_unreachable_private_chat(Forbidden('User is deactivated')))
        self.assertTrue(store._is_unreachable_private_chat(BadRequest('Chat not found')))
        for exc in (NetworkError('Timed out'), RetryAfter(2), Forbidden('Not enough rights'),
                    BadRequest('Bad markup')):
            self.assertFalse(store._is_unreachable_private_chat(exc))
