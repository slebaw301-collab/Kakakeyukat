import asyncio
import hashlib
import hmac
import io
import json
import os
import unittest
import uuid
import zipfile
from contextlib import closing
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch

import psycopg2
from psycopg2 import sql
from psycopg2.extensions import make_dsn
from telegram.error import TimedOut

import database_backup
import order_delivery
from test_premium_emoji import store


@unittest.skipUnless(os.getenv("TEST_DATABASE_URL"), "Requires isolated PostgreSQL")
class OperationTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.admin_dsn = os.environ["TEST_DATABASE_URL"]
        self.databases = []
        self.dsn = self.new_database("source")
        self.env = patch.object(store, "DATABASE_URL", self.dsn)
        self.env.start()
        self.addCleanup(self.env.stop)
        store.init_pool()
        self.addCleanup(store._pool.closeall)
        self.migrate()
        store._invalidate_admin_ids_cache()
        self.addCleanup(store._invalidate_admin_ids_cache)

    def new_database(self, kind):
        name = f"hyper_store_{kind}_{uuid.uuid4().hex[:12]}"
        with closing(psycopg2.connect(self.admin_dsn)) as conn, conn.cursor() as cursor:
            conn.autocommit = True
            cursor.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        self.databases.append(name)
        return make_dsn(self.admin_dsn, dbname=name)

    def tearDown(self):
        with closing(psycopg2.connect(self.admin_dsn)) as conn, conn.cursor() as cursor:
            conn.autocommit = True
            for name in self.databases:
                cursor.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))

    @staticmethod
    def migrate():
        store._claim_free.migrate()
        store.init_db(seed_products=False)
        store._delivery_schema_sync()
        store._backup_schema_sync()
        store._admin_schema_sync()
        store._blast_schema_sync()

    def execute(self, query, parameters=()):
        with store.db_session_safe() as conn, conn.cursor() as cursor:
            cursor.execute(query, parameters)
            return cursor.fetchall() if cursor.description else None

    def seed(self):
        self.execute("""
            INSERT INTO products(paket_id,nama,harga,link) VALUES
            ('test', 'Produk Uji', 5000, 'https://example.test/access')
        """)
        self.execute("""
            INSERT INTO orders(user_id, user_name, paket_id, order_id, harga_dibayar, provider_transaction_id)
            VALUES (20,'Buyer Uji','test','HFB-20-20261130050000-TEST',5000,'fixture-provider')
        """)
        return "HFB-20-20261130050000-TEST"

    async def test_maintenance_settings_cache_roles_preview_and_restart(self):
        panel = store._MAINTENANCE_PANEL
        context = NS(user_data={}, bot_data={})

        def update_for(user, action=None, message=None):
            query = (NS(from_user=NS(id=user), data=f'{panel}|{action}', answer=AsyncMock(),
                        edit_message_text=AsyncMock()) if action is not None else None)
            return NS(effective_user=NS(id=user), effective_chat=NS(id=user, type='private'),
                      callback_query=query, message=message)

        with patch.multiple(store, _settings_cache={}, _settings_cache_versions={}, _settings_cache_locks={}):
            owner = store.ADMIN_ID
            await store.add_admin(83, "Admin Uji", owner)
            grant = await store._change_super_admin(owner, 84)
            self.assertTrue(grant)
            store._invalidate_admin_ids_cache()
            await store.set_setting("maintenance", "0")
            await store.set_setting("fixture_maintenance_unrelated", "keep")
            await store.admpanel_setting_maintenance(update_for(owner, 'on'), context)
            for authorized in (owner, 83, 84):
                self.assertFalse(await store._intercept_maintenance(update_for(authorized, 'buyer')))
            denied = update_for(85, 'off')
            await store.admpanel_setting_maintenance(denied, context)
            denied.callback_query.edit_message_text.assert_not_awaited()
            self.assertTrue(await store.is_maintenance())

            await store.admpanel_setting_maintenance(update_for(owner, 'toast'), context)
            message = NS(reply_text=AsyncMock())
            editor = update_for(owner, message=message)
            self.assertTrue(await store._maintenance_text_input(editor, context, 'x' * 201))
            self.assertEqual(await store.get_setting("maintenance_toast", store._MAINTENANCE_TOAST),
                             store._MAINTENANCE_TOAST)
            self.assertTrue(await store._maintenance_text_input(editor, context, 'Toko jeda dulu'))
            await store.admpanel_setting_maintenance(update_for(owner, 'message'), context)
            self.assertTrue(await store._maintenance_text_input(editor, context, 'Pesan <b>literal</b>'))
            preview = update_for(owner, 'preview')
            await store.admpanel_setting_maintenance(preview, context)
            preview.callback_query.edit_message_text.assert_awaited_once()
            self.assertEqual(preview.callback_query.edit_message_text.call_args.args[0], 'Pesan <b>literal</b>')
            self.assertIsNone(preview.callback_query.edit_message_text.call_args.kwargs['parse_mode'])
            store._settings_cache.clear()
            toast = update_for(owner, 'preview_toast')
            await store.admpanel_setting_maintenance(toast, context)
            toast.callback_query.answer.assert_awaited_once_with(text='Toko jeda dulu', show_alert=False, cache_time=0)

            await store.remove_admin(83)
            await store._change_super_admin(owner, 84, remove=True)
            store._invalidate_admin_ids_cache()
            for revoked in (83, 84):
                self.assertTrue(await store._intercept_maintenance(update_for(revoked, 'buyer')))
            await store.admpanel_setting_maintenance(update_for(owner, 'reset'), context)
            self.assertEqual(await store.get_setting('maintenance_toast'), 'Toko jeda dulu')
            await store.admpanel_setting_maintenance(update_for(owner, 'reset_confirm'), context)
            self.assertTrue(await store.is_maintenance())
            self.assertIsNone(await store.get_setting('maintenance_toast'))
            self.assertIsNone(await store.get_setting('maintenance_message'))
            self.assertEqual(await store.get_setting('fixture_maintenance_unrelated'), 'keep')
            await store.admpanel_setting_maintenance(update_for(owner, 'off'), context)
            self.assertFalse(await store._intercept_maintenance(update_for(85, 'buyer')))

    async def test_unresolved_invoice_reservation_concurrency_restart_and_zip(self):
        self.seed()
        attempts = [store.run_db(store._reserve_invoice_sync, 72, "Buyer Uji", "test",
                                 f'fixture-order-{n}', 5000, 0, 'gopay') for n in range(8)]
        reserved = await asyncio.gather(*attempts)
        self.assertEqual(reserved.count(None), 1)
        order_id = next(row['order_id'] for row in reserved if row)
        self.assertTrue(all(row is None or row['order_id'] == order_id for row in reserved))
        self.assertNotEqual(await store.run_db(store._reserve_invoice_sync, 20, "Existing", "test",
                                               "fixture-block", 5000, 0, 'gopay'), None)
        self.migrate()
        row = await store.get_order_by_id(order_id)
        self.assertEqual((row['status'], row['provider_transaction_id']), ('invoice_unresolved', None))
        with patch.object(store, '_start_payment_task') as start:
            await store._restore_waiting_payments(None)
            self.assertNotIn(order_id, [entry.kwargs["order_id"] for entry in start.call_args_list])
        backup, _ = database_backup.build_archive(store._read_backup_snapshot_sync())
        tables = database_backup.read_archive(io.BytesIO(backup.getvalue()))
        self.assertTrue(any(row['order_id'] == order_id and row['status'] == 'invoice_unresolved'
                            for row in tables['orders']))
        self.assertEqual((await store.get_start_snapshot(72))['unresolved_order_id'], order_id)
        self.assertIsNone(await store.get_active_order(72))  # no active QR was issued
        other = await store.run_db(store._reserve_invoice_sync, 78, "Other buyer", "test",
                                   "fallback", 5000, 0, 'shopeepay')
        self.assertIsNone(other)
        self.assertTrue(await store.run_db(store._switch_invoice_provider_sync, order_id, 'gopay', 'shopeepay'))
        invoice = dict(amount=5000, fee=100, provider_transaction_id='known-shopee', provider_status='pending')
        applied = await store.run_db(store._finish_invoice_creation_sync, order_id, 'shopeepay', invoice, store.now_wib())
        self.assertEqual((applied['status'], applied['harga_dibayar']), ('waiting', 5100))
        self.assertFalse(await store.run_db(store._switch_invoice_provider_sync, order_id, 'shopeepay', 'gopay'))

    async def test_maintenance_transition_does_not_interrupt_submitted_invoice(self):
        self.seed()
        packet = await store.get_product("test")
        user = 77
        message = NS(message_id=1, edit_text=AsyncMock())
        bot = NS(send_message=AsyncMock(return_value=message), send_photo=AsyncMock(return_value=message),
                 delete_message=AsyncMock())
        update = NS(effective_chat=NS(id=user, type='private'))
        context = NS(bot=bot, user_data={}, bot_data={})
        invoice = dict(amount=5000, fee=0, provider_transaction_id='during-maint',
                       provider_status='pending', qr_string='offline-qr')
        dispatched = asyncio.Event()
        provider_complete = asyncio.Event()

        async def gateway(amount, prepare):
            self.assertIsNone(await prepare('gopay'))
            dispatched.set()
            await provider_complete.wait()
            return invoice, 'ok'

        def stop_background(job, **kwargs):
            job.close()

        with patch.multiple(store, _settings_cache={}, _settings_cache_versions={}, _settings_cache_locks={},
                            create_transaction_qris=AsyncMock(side_effect=gateway),
                            _start_payment_task=lambda *args, **kwargs: None, spawn_background=stop_background):
            await store.set_setting('maintenance', '0')
            pending = asyncio.create_task(store._buat_order_baru(update, context, None, user, 'Uji', packet))
            await asyncio.wait_for(dispatched.wait(), timeout=2)
            await store.set_setting('maintenance', '1')
            provider_complete.set()
            await pending
            bot.send_photo.assert_awaited_once()
            row = await store.get_order_by_provider_transaction_id('during-maint')
            self.assertEqual(row['status'], 'waiting')
            self.assertTrue(await store._apply_payment_evidence(row, 5000, 'paid', bot=None))
            self.assertFalse(await store._apply_payment_evidence(row, 5000, 'paid', bot=None))
            self.assertEqual((await store.get_order_by_id(row['order_id']))['status'], 'completed')
            self.assertTrue(any(order['order_id'] == row['order_id'] for order in await store._delivery_recovery_batch(0)))

    async def test_buyer_pre_gateway_maintenance_gate_and_admin_bypass(self):
        self.seed()
        packet = await store.get_product('test')
        message = NS(message_id=1, edit_text=AsyncMock())
        bot = NS(send_message=AsyncMock(return_value=message), send_photo=AsyncMock(return_value=message))
        submitted = []

        async def gateway(amount, prepare):
            stop = await prepare('gopay')
            if stop:
                return None, stop
            submitted.append(amount)
            return None, 'unavailable'

        with patch.multiple(store, _settings_cache={}, _settings_cache_versions={}, _settings_cache_locks={},
                            create_transaction_qris=AsyncMock(side_effect=gateway)):
            await store.set_setting('maintenance','1')
            for user in (store.ADMIN_ID + 222, store.ADMIN_ID):
                update = NS(effective_chat=NS(id=user, type='private'))
                context = NS(bot=bot, user_data={}, bot_data={})
                await store._buat_order_baru(update, context, None, user, 'Fixture', packet)
            self.assertEqual(submitted, [5000])
            self.assertEqual(message.edit_text.await_args_list[0].args[0], store._MAINTENANCE_MESSAGE)
            rows = self.execute("SELECT status FROM orders WHERE user_id IN (%s,%s)",
                                (store.ADMIN_ID + 222, store.ADMIN_ID))
            self.assertEqual([row['status'] for row in rows], ['invoice_failed', 'invoice_failed'])

    async def test_archive_round_trip_restores_rows_relationships_and_sequence(self):
        order_id = self.seed()
        self.execute("SELECT setval('orders_id_seq', 57)")
        self.execute("""
            INSERT INTO banned_users(user_id,banned_at) VALUES (90,'fixture');
            INSERT INTO testimonials(order_id,status) VALUES ('test-review','approved');
            INSERT INTO settings(key,value) VALUES ('emoji_fixture','123');
            INSERT INTO admins(user_id,added_by,added_at) VALUES (70,1,'fixture');
            INSERT INTO super_admins(user_id,added_by,grant_id) VALUES (71,1,'fixture-grant');
            INSERT INTO cooldowns VALUES (20,NOW());
            INSERT INTO claim_free_claims(user_id,claimed_at) VALUES (20,NOW());
            INSERT INTO claim_free_invites(invite_link,user_id,chat_id,config_version,expires_at)
                VALUES ('https://t.me/+fixture',20,-10020,0,NOW());
            INSERT INTO claim_free_backup_requests VALUES (-10030,20,NOW(),TRUE);
            INSERT INTO broadcast_jobs(admin_id,nonce,body,status,payload)
                VALUES (71,'fixture','Text','completed','{"mode":"fixture"}');
            INSERT INTO broadcast_recipients(job_id,user_id) VALUES (1,20);
            INSERT INTO broadcast_destinations(chat_id,title,chat_type) VALUES (-10040,'Uji','channel');
        """)
        history_id = store._backup_status_sync("manual")
        store._backup_status_sync(backup_id=history_id, status="success", integrity=True)
        payload = store._read_backup_snapshot_sync()
        archive, size = database_backup.build_archive(payload)
        self.assertGreater(size, 0)
        self.assertEqual(database_backup.read_archive(archive), payload)
        archive.seek(0)
        with zipfile.ZipFile(archive) as original, zipfile.ZipFile(corrupt := io.BytesIO(), "w") as copy:
            for name in original.namelist():
                copy.writestr(name, b"changed" if name == "orders.csv" else original.read(name))
        with self.assertRaisesRegex(ValueError, "Checksum"):
            database_backup.read_archive(corrupt)
        target = self.new_database("restore")
        origin_pool = store._pool
        with patch.object(store, "DATABASE_URL", target):
            store.init_pool()
            try:
                self.migrate()
                with closing(psycopg2.connect(target)) as conn:
                    database_backup.restore(conn, payload)
                restored = store._read_backup_snapshot_sync()
                for table in database_backup.TABLES:
                    self.assertEqual(restored[table], payload[table], table)
                self.assertEqual(restored["sequences"], payload["sequences"])
                self.assertEqual(self.execute("SELECT nextval('orders_id_seq') AS id")[0]["id"], 58)
                self.assertEqual(restored["orders"][0]["order_id"], order_id)
                with closing(psycopg2.connect(target)) as conn, self.assertRaisesRegex(ValueError, "sudah berisi"):
                    database_backup.restore(conn, payload)
            finally:
                store._pool.closeall()
                store._pool = origin_pool

    async def test_restore_command_on_fresh_local_database(self):
        import subprocess
        import sys
        import tempfile
        from pathlib import Path

        self.seed()
        archive, _ = database_backup.build_archive(store._read_backup_snapshot_sync())
        target_dsn = self.new_database("restore")
        parsed = psycopg2.extensions.parse_dsn(target_dsn)
        connection_type = (["--local-tcp"] if parsed.get("host") == "127.0.0.1"
                           else ["--socket-dir", parsed["host"]] if parsed.get("host", "").startswith("/") else [])
        if parsed.get("host") not in ("127.0.0.1", None) and not connection_type:
            self.skipTest("Restore command tested with a local PostgreSQL socket or loopback")
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "fixture.zip"
            path.write_bytes(archive.getbuffer())
            env = os.environ.copy()
            if parsed.get("password"):
                env["PGPASSWORD"] = parsed["password"]
            result = await asyncio.to_thread(
                subprocess.run, [sys.executable, "database_backup.py", str(path), "--database", parsed["dbname"],
                                 "--user", parsed.get("user", "postgres"), "--port", parsed.get("port", "5432"),
                                 *connection_type], env=env, capture_output=True, text=True,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
        with closing(psycopg2.connect(target_dsn)) as conn, conn.cursor() as cursor:
            cursor.execute("SELECT harga_dibayar FROM orders")
            self.assertEqual(cursor.fetchone(), (5000,))

    async def test_waiting_payment_recovers_without_expiring_during_provider_outage(self):
        order_id = self.seed()
        with patch.object(store, "_start_payment_task") as start:
            await store._restore_waiting_payments(None)
        self.assertEqual(start.call_args.kwargs["order_id"], order_id)
        self.assertEqual(start.call_args.kwargs["amount"], 5000)
        self.execute("UPDATE orders SET payment_expires_at=NOW() - INTERVAL '1 minute'")
        paid = {"amount": 5000, "status": "completed", "provider_status": "settlement"}
        with patch.object(store, "_autogopay_get_status", AsyncMock(side_effect=[None, paid])) as lookup, \
             patch.object(store, "cancel_transaction", AsyncMock()) as cancel:
            await store._payment_poll_loop(None, order_id, "test", 20, "Buyer Uji", 5000, 0)
            lookup.assert_not_awaited()
            [restored] = await store._overdue_payment_batch(0)
            self.assertEqual(restored["status"], "payment_review")
            self.assertIsNone(restored["payment_verified_at"])
            with patch.object(store, "_start_payment_task") as fresh_poll:
                await store._restore_waiting_payments(None)
                fresh_poll.assert_not_called()
            await store._check_provider_order(None, restored, deadline_reached=True)
            self.assertEqual((await store.get_order_by_id(order_id))["status"], "payment_review")
            await store._check_provider_order(None, restored, deadline_reached=True)
        self.assertEqual(lookup.await_count, 2)
        cancel.assert_not_awaited()
        self.assertEqual((await store.get_order_by_id(order_id))["status"], "completed")
        self.assertEqual(await store._overdue_payment_batch(0), [])

    async def test_expiry_uses_bound_provider_evidence_and_late_settlement_is_once(self):
        order_id = self.seed()
        self.execute("UPDATE orders SET buyer_msg_id=510, admin_msg_id=511")
        order = await store.get_order_by_id(order_id)
        expired = {"status": "expired", "provider_status": "expired"}
        buyer = NS(send_message=AsyncMock(), delete_message=AsyncMock(), rate_limiter=None)

        async def blocked_lookup(*args):
            await asyncio.Future()

        with patch.object(store, "_autogopay_get_status", AsyncMock(side_effect=blocked_lookup)) as lookup, \
             patch.object(store, "kirim_notif", AsyncMock(side_effect=[616, 617])) as notify, \
             patch.object(store, "cancel_transaction", AsyncMock()) as cancel:
            self.assertFalse(await store._check_provider_order(buyer, order, lookup_timeout=0.01))
            await asyncio.gather(
                store._check_provider_order(buyer, order, deadline_reached=True),
                store._check_provider_order(buyer, order, deadline_reached=True),
            )
            lookup.assert_awaited_once()
            buyer.send_message.assert_awaited_once()
            notice = buyer.send_message.call_args.kwargs
            self.assertEqual(notice["parse_mode"], "HTML")
            self.assertEqual(notice["text"], (
                "⏰ <b>SESI PEMBAYARAN BERAKHIR</b>\n"
                "━━━━━━━━━━━━━━━━━━━━\n\n"
                "Waktu pembayaran telah habis.\n\n"
                "Silakan tunggu sebentar sebelum membuat pesanan baru.\n\n"
                "Jika saldo sudah terpotong, segera hubungi admin.\n\n"
                "Ketik /start untuk kembali ke menu utama."
            ))
            self.assertIn("Invoice baru ditahan", store._unresolved_invoice_text(order_id, "payment_review"))
            self.assertIn("PEMBAYARAN DIREKONSILIASI", notify.call_args.args[1])
            review = await store.get_order_by_id(order_id)
            self.assertEqual((review["status"], review["admin_msg_id"]), ("payment_review", 616))
            lookup.side_effect = None
            lookup.return_value = expired
            await store._check_provider_order(buyer, review, deadline_reached=True)

        buyer.send_message.assert_awaited_once()
        self.assertEqual(sum(call.kwargs["message_id"] == 510 for call in buyer.delete_message.await_args_list), 1)
        self.assertEqual(notify.await_count, 2)
        self.assertIn("ORDER EXPIRED", notify.call_args.args[1])
        cancel.assert_not_awaited()
        row = await store.get_order_by_id(order_id)
        self.assertEqual((row["status"], row["admin_msg_id"], row["payment_verified_at"]),
                         ("expired", 617, None))
        self.assertGreater(await store.get_cooldown_sisa_db(20), 0)
        attempts = await asyncio.gather(
            *(store._apply_payment_evidence({"order_id": order_id}, 5000, "settlement", bot=None)
              for _ in range(2))
        )
        self.assertEqual(attempts.count(True), 1)
        self.assertEqual((await store.get_order_by_id(order_id))["status"], "completed")

    async def test_missing_identifier_and_not_found_remain_unverified(self):
        order_id = self.seed()
        self.execute("UPDATE orders SET payment_expires_at=NOW() - INTERVAL '1 minute'")
        original = await store.get_order_by_id(order_id)
        missing = {"status": "not_found", "provider_status": "not_found"}
        with patch.object(store, "_autogopay_get_status", AsyncMock(return_value=missing)):
            await store._check_provider_order(None, original, deadline_reached=True)
            [review] = await store._overdue_payment_batch(0)
            await store._check_provider_order(None, review, deadline_reached=True)
        [queued] = await store._overdue_payment_batch(0)
        self.assertEqual((queued["status"], queued["provider_status"], queued["payment_verified_at"]),
                         ("payment_review", "not_found", None))
        self.execute("UPDATE orders SET provider_transaction_id=NULL")
        [queued] = await store._overdue_payment_batch(0)
        with patch.object(store, "_autogopay_get_status", AsyncMock()) as lookup:
            await store._check_provider_order(None, queued, deadline_reached=True)
            lookup.assert_not_awaited()
        self.assertEqual((await store.get_order_by_id(order_id))["status"], "payment_review")
        self.assertEqual((await store.get_start_snapshot(20))["unresolved_order_id"], order_id)

    async def test_backup_manager_records_document_success_and_rejection(self):
        from telegram.error import BadRequest

        self.seed()
        api = NS(send_document=AsyncMock(side_effect=[None, BadRequest("fixture")]))
        self.assertTrue(await store._kirim_backup(api))
        self.assertFalse(await store._kirim_backup(api))
        fail, success = await store.run_db_admin(store._backup_status_sync)
        self.assertEqual([fail["status"], success["status"]], ["failed", "success"])
        self.assertTrue(success["integrity_ok"])
        self.assertGreater(success["size_bytes"], 0)
        self.assertTrue(all(call.kwargs["chat_id"] == store.ADMIN_ID for call in api.send_document.await_args_list))

    async def test_invalid_webhook_leaves_near_deadline_invoice_for_polling(self):
        order_id = self.seed()
        self.execute("UPDATE orders SET payment_expires_at=NOW()+INTERVAL '10 seconds'")
        response = await store.autogopay_webhook_handler(
            NS(read=AsyncMock(return_value=b'{}'), headers={"X-Signature": "invalid"})
        )
        self.assertEqual(response.status, 401)
        self.assertIsNone((await store.get_order_by_id(order_id))["payment_verified_at"])
        with patch.object(store, "_autogopay_get_status", AsyncMock(return_value={
            "status": "completed", "provider_status": "settlement", "amount": 5000,
        })):
            await store._payment_poll_loop(None, order_id, "test", 20, "Buyer Uji", 5000, 0)
        self.assertEqual((await store.get_order_by_id(order_id))["status"], "completed")

    async def test_cancel_review_recovers_after_cancel_failure_and_settles_once(self):
        order_id = self.seed()
        waiting = await store.get_order_by_id(order_id)
        self.assertEqual(await store.update_order_status(order_id, "cancelled"), 20)
        # An ambiguous acknowledgement and a stale poll must leave the row recoverable.
        with patch.object(store, "_autogopay_cancel_transaction", AsyncMock(return_value={"success": True})):
            await store.cancel_transaction(order_id)
        await store.update_order_provider_status(order_id, "pending")
        cancelled, = await store._overdue_payment_batch(0)
        self.assertEqual(cancelled["provider_status"], "cancel_review")
        self.assertEqual(cancelled["provider_transaction_id"], "fixture-provider")
        self.execute("""INSERT INTO orders(user_id,paket_id,order_id,harga_dibayar,provider_transaction_id)
                        VALUES (20,'test','replacement',5000,'replacement-provider')""")

        body = json.dumps({"event": "transaction.received", "transaction": {
            "payment_method": "QRIS", "id": "fixture-provider", "status": "settlement", "amount": 5000,
        }}).encode()
        signature = hmac.new(store.AUTOGOPAY_API_KEY.encode(), body, hashlib.sha256).hexdigest()
        request = NS(read=AsyncMock(return_value=body), headers={"X-Signature": signature})
        bot = NS()
        tasks = []

        def schedule(coro, **kwargs):
            tasks.append(asyncio.create_task(coro))

        with patch.multiple(
            store, _current_bot=bot, spawn_background=schedule, kirim_notif=AsyncMock(),
            _process_completed_order_delivery=AsyncMock(),
            _autogopay_get_status=AsyncMock(return_value={
                "status": "completed", "provider_status": "settlement", "amount": 5000,
            }),
        ):
            reply, _, _ = await asyncio.gather(
                store.autogopay_webhook_handler(request),
                store._check_provider_order(bot, waiting),
                store._check_provider_order(bot, cancelled, deadline_reached=True),
            )
            await asyncio.gather(*tasks)
            self.assertEqual(reply.status, 200)
            store.kirim_notif.assert_awaited_once()
            store._process_completed_order_delivery.assert_not_awaited()
        old = await store.get_order_by_id(order_id)
        self.assertEqual((old["status"], old["delivery_status"]), ("cancelled", "not_sent"))
        self.assertIsNotNone(old["payment_verified_at"])
        self.assertEqual((await store.get_order_by_id("replacement"))["status"], "waiting")
        self.assertEqual(await store._overdue_payment_batch(0), [])

    async def test_cancel_review_requires_final_status_or_escalates_at_cutoff(self):
        order_id = self.seed()
        await store.update_order_status(order_id, "cancelled")
        for expired_window in (False, True):
            if expired_window:
                self.execute("UPDATE orders SET payment_expires_at=NOW()-INTERVAL '25 hours'")
            row, = await store._overdue_payment_batch(0)
            with patch.object(store, "_autogopay_get_status", AsyncMock(return_value=None)), \
                 patch.object(store, "kirim_notif", AsyncMock()) as notify:
                self.assertEqual(await store._check_provider_order(NS(), row), expired_window)
                self.assertEqual(notify.await_count, int(expired_window))
        self.assertEqual(await store._overdue_payment_batch(0), [])
        self.assertEqual((await store.get_order_by_id(order_id))["provider_status"], "cancel_unconfirmed")

    async def test_cancel_review_closes_on_confirmed_cancel_for_gopay(self):
        order_id = self.seed()
        await store.update_order_status(order_id, "cancelled")
        row, = await store._overdue_payment_batch(0)
        with patch.object(store, "_autogopay_get_status", AsyncMock(return_value={"status": "cancelled"})):
            await store._check_provider_order(None, row)
        self.assertEqual(await store._overdue_payment_batch(0), [])
        self.assertIsNone((await store.get_order_by_id(order_id))["payment_verified_at"])

    async def test_webhook_poll_concurrency_and_restart_delivery_once(self):
        order_id = self.seed()
        event = {
            "event": "transaction.received",
            "transaction": {"payment_method": "QRIS", "id": "fixture-provider",
                            "status": "settlement", "amount": 5000},
        }

        def request():
            body = json.dumps(event).encode()
            signature = hmac.new(store.AUTOGOPAY_API_KEY.encode(), body, hashlib.sha256).hexdigest()
            return NS(read=AsyncMock(return_value=body), headers={"X-Signature": signature})

        event["transaction"]["amount"] = 4500
        self.assertEqual((await store.autogopay_webhook_handler(request())).status, 400)
        self.assertEqual((await store.get_order_by_id(order_id))["status"], "waiting")
        event["transaction"]["amount"] = 5000.25
        self.assertEqual((await store.autogopay_webhook_handler(request())).status, 400)
        event["transaction"]["amount"] = 5000
        with patch.object(store, "_current_bot", None):
            webhook, _ = await asyncio.gather(
                store.autogopay_webhook_handler(request()),
                store._handle_payment_success(None, order_id, "test", 20, "Buyer Uji", 5000,
                                              {"status": "completed", "amount": 5000}),
            )
        self.assertEqual(webhook.status, 200)
        record = await store.get_order_by_id(order_id)
        self.assertEqual(record["status"], "completed")
        self.assertIsNotNone(record["payment_verified_at"])
        self.assertEqual([row["order_id"] for row in await store._delivery_recovery_batch(0)], [order_id])
        api = NS(send_message=AsyncMock(return_value=NS(message_id=101)))
        product = await store.get_resend_product("test")
        outcomes = await asyncio.gather(
            store._deliver_paid_access(api, record, product), store._deliver_paid_access(api, record, product),
        )
        self.assertEqual(sorted(status for status, _ in outcomes), ["busy", "sent"])
        api.send_message.assert_awaited_once()
        self.assertEqual(await store._delivery_recovery_batch(0), [])
        self.assertEqual((await store.get_order_by_id(order_id))["buyer_msg_id"], 101)

    async def test_timeout_needs_review_and_no_automatic_resend(self):
        order_id = self.seed()
        await store._apply_payment_evidence({"order_id": order_id}, 5000, "settlement", bot=None)
        order = await store.get_order_by_id(order_id)
        group = await store.get_resend_product("test")
        fake = NS(send_message=AsyncMock(side_effect=TimedOut))
        outcome, _ = await store._deliver_paid_access(fake, order, group, mode="resend")
        self.assertEqual(outcome, "uncertain")
        outcome, _ = await store._deliver_paid_access(fake, order, group, mode="resend")
        self.assertEqual(outcome, "busy")
        self.assertEqual(sum(call.kwargs["chat_id"] == 20 for call in fake.send_message.await_args_list), 1)
        self.assertEqual((await store.get_order_by_id(order_id))["status"], "completed")
        self.assertTrue(await store._order_transition(order_delivery.reconcile, order_id, False))
        self.assertFalse(await store._order_transition(order_delivery.reconcile, order_id, False))

    async def test_preparing_restart_is_retryable_but_dispatching_is_uncertain(self):
        order_id = self.seed()
        await store._apply_payment_evidence({"order_id": order_id}, 5000, "settlement", bot=None)
        first = await store._order_transition(order_delivery.claim, order_id, 20, "automatic")
        self.execute("UPDATE orders SET delivery_updated_at=NOW() - INTERVAL '4 minutes'")
        [recovered] = await store._delivery_recovery_batch(0)
        self.assertEqual(recovered["delivery_token"], first)
        second = await store._order_transition(order_delivery.claim, order_id, 20, "automatic")
        self.assertNotEqual(first, second)
        product = await store.get_resend_product("test")
        self.assertFalse(await store._order_transition(order_delivery.dispatch, order_id, first, product, product["link"]))
        self.assertTrue(await store._order_transition(order_delivery.dispatch, order_id, second, product, product["link"]))
        self.execute("UPDATE orders SET delivery_updated_at=NOW() - INTERVAL '4 minutes'")
        [review] = await store._delivery_recovery_batch(0)
        self.assertEqual(review["delivery_status"], "uncertain")
        self.assertEqual(review["delivery_candidate"], product["link"])

    async def test_current_group_only_and_previous_manual_grant(self):
        order_id = self.seed()
        await store._apply_payment_evidence({"order_id": order_id}, 5000, "settlement", bot=None)
        self.execute("UPDATE products SET group_chat_id='-100100',requires_paket_ids='another'")
        order = await store.get_order_by_id(order_id)
        product = await store.get_resend_product("test")
        self.assertEqual(store._check_join_request_sync(20, -100100), (True, False))
        self.assertEqual(store._check_join_request_sync(21, -100100), (True, False))
        self.assertEqual(store._check_join_request_sync(20, -100200), (False, False))
        fake = NS(id=3, get_chat=AsyncMock(return_value=NS(id=-100100,type="supergroup")),
                  get_chat_member=AsyncMock(return_value=NS(status="member")),
                  create_chat_invite_link=AsyncMock(), send_message=AsyncMock())
        state, _ = await store._deliver_paid_access(fake, order, product, mode="manual")
        self.assertEqual(state, "failed")
        fake.create_chat_invite_link.assert_not_awaited()
        fake.send_message.assert_not_awaited()
        self.execute("UPDATE orders SET delivery_status='sent',sent_link='https://t.me/+legacy'")
        self.assertEqual(store._check_join_request_sync(20, -100100), (True, True))
        self.execute("UPDATE orders SET delivery_updated_at=NOW() - INTERVAL '11 seconds'")
        self.execute("UPDATE products SET group_chat_id='-100200'")
        fake.get_chat.return_value = NS(id=-100200, type="supergroup")
        fake.get_chat_member.return_value = NS(status="administrator", can_invite_users=True)
        fake.create_chat_invite_link.return_value = NS(invite_link="https://t.me/+new", is_revoked=False)
        fake.send_message.return_value = NS(message_id=101)
        outcome, _ = await store._deliver_paid_access(fake, await store.get_order_by_id(order_id),
                                                      await store.get_resend_product("test"), mode="resend")
        self.assertEqual(outcome, "sent")
        self.assertEqual(fake.create_chat_invite_link.await_args.kwargs["chat_id"], -100200)
        self.assertEqual((await store.get_order_by_id(order_id))["sent_link"], "https://t.me/+new")

    async def test_role_revocation_invalidates_cached_admin_and_protects_owner(self):
        await store.add_admin(30, "Existing", store.ADMIN_ID)
        self.assertTrue(await store.is_admin(30))
        self.assertFalse(await store.is_super_admin(30))
        self.assertIsNone(await store._change_super_admin(30, 31))
        self.assertIsNone(await store._change_super_admin(store.ADMIN_ID, store.ADMIN_ID, remove=True))
        grant = await store._change_super_admin(store.ADMIN_ID, 31)
        store._invalidate_admin_ids_cache()
        self.assertTrue(await store.is_super_admin(31))
        self.assertTrue(await store.is_admin(31))
        self.assertTrue(await store._change_super_admin(31, 32))
        self.assertEqual(await store._change_super_admin(32, 31, remove=True), grant)
        store._invalidate_admin_ids_cache()
        self.assertFalse(await store.is_super_admin(31))
        self.assertFalse(await store.is_admin(31))
        self.assertTrue(await store.is_admin(30))
        self.assertIn(grant, await store._monitor_grant_revocations())

    async def test_backup_request_evidence_expires_and_observed_departure_invalidates(self):
        self.execute("UPDATE claim_free_config SET backup_chat=-10020,backup_join_request=TRUE WHERE id=1")
        current = store.now_utc()
        await store._claim_free.call("backup_request", -10020, 20, current, True)
        self.assertTrue(await store._claim_free.call("has_backup_request", -10020, 20))
        self.execute("UPDATE claim_free_backup_requests SET event_at=NOW() - INTERVAL '31 minutes'")
        self.assertFalse(await store._claim_free.call("has_backup_request", -10020, 20))
        self.assertTrue(await store._claim_free.call("backup_request_unresolved", -10020, 20))
        await store._claim_free.call("backup_request", -10020, 20, current, False)
        await store._claim_free.call("backup_request", -10020, 20, current, True)
        self.assertFalse(await store._claim_free.call("backup_request_unresolved", -10020, 20))


class AdminSurfaceTests(unittest.IsolatedAsyncioTestCase):
    async def test_guard_disallows_group_and_mismatched_private_chat(self):
        run = AsyncMock()
        guarded = store.admin_callback(run)
        user = NS(id=store.ADMIN_ID)
        query = NS(answer=AsyncMock())
        for chat in (NS(id=-100, type="group"), NS(id=user.id + 1, type="private")):
            await guarded(NS(effective_user=user, effective_chat=chat, callback_query=query), None)
        run.assert_not_awaited()
        await guarded(NS(effective_user=user, effective_chat=NS(id=user.id, type="private")), None)
        run.assert_awaited_once()

    async def test_system_health_uses_real_probe_interfaces_and_shared_cache(self):
        bot = NS(get_me=AsyncMock(return_value=object()))
        with patch.object(store, "_health_snapshot", None), \
             patch.object(store, "_probe_database", AsyncMock(return_value=True)) as database, \
             patch.object(store, "_overdue_payment_batch", AsyncMock(return_value=3)), \
             patch.object(store, "_probe_gateway_connection", AsyncMock()), \
             patch.object(store, "_account_monitor", None), patch.object(store, "_gateway_observations", {}):
            results = await asyncio.gather(*(store._health_snapshot_text(bot, running=True) for _ in range(3)))
        self.assertEqual(len(set(results)), 1)
        bot.get_me.assert_awaited_once()
        database.assert_awaited_once()
        self.assertIn("Database · Normal", results[0])
        self.assertNotIn("Account Monitor", results[0])
        self.assertIn("GoPay · Cek transaksi · Belum Diperiksa", results[0])
        self.assertIn("Lewat batas, belum direkonsiliasi · 3", results[0])
