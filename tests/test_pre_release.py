import asyncio
import os
import subprocess
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import test_operations_release as fixtures
from test_operations_release import order_delivery, store


@unittest.skipUnless(os.getenv("TEST_DATABASE_URL"), "Requires isolated PostgreSQL")
class PreReleaseDatabaseTests(unittest.IsolatedAsyncioTestCase):
    setUp = fixtures.OperationTests.setUp
    tearDown = fixtures.OperationTests.tearDown
    migrate = staticmethod(fixtures.OperationTests.migrate)
    new_database = fixtures.OperationTests.new_database
    execute = fixtures.OperationTests.execute
    seed = fixtures.OperationTests.seed

    async def test_currently_confirmed_late_settlements_are_actionable(self):
        order_id = self.seed()
        self.execute("UPDATE orders SET status='expired' WHERE order_id=%s", (order_id,))
        replies = await asyncio.gather(
            *[store._apply_payment_evidence({'order_id': order_id}, 5000, 'paid', bot=None) for _ in range(4)]
        )
        self.assertEqual(sum(replies), 1)
        self.assertEqual((await store.get_order_by_id(order_id))["status"], "completed")

        target = "HFB-20-20261130050001-LATE"
        self.execute("""INSERT INTO orders(user_id,paket_id,order_id,harga_dibayar,status,provider_transaction_id)
                        VALUES(20,'test',%s,5000,'cancelled','fixture-late')""", (target,))
        self.assertIsNone(await store._order_transition(order_delivery.complete_reviewed_payment,target))
        await store._apply_payment_evidence({"order_id":target},5000,"settlement",bot=None)
        row = await store.get_order_by_id(target)
        self.assertEqual(row["status"],"cancelled")
        self.assertIn("dl|late|",store._order_delivery_markup(row).inline_keyboard[0][0].callback_data)
        self.assertEqual((await store._order_transition(order_delivery.complete_reviewed_payment,target))["status"],"completed")
        self.assertIsNone(await store._order_transition(order_delivery.complete_reviewed_payment,target))

    async def test_dispatch_marker_survives_migration_and_legacy_ambiguous_rows_do_not_replay(self):
        order_id = self.seed()
        self.execute("UPDATE orders SET status='completed',provider_status='settlement' WHERE order_id=%s",(order_id,))
        self.assertEqual(await store._delivery_recovery_batch(0), [])
        self.assertIsNotNone(store._order_delivery_markup(await store.get_order_by_id(order_id)))
        product=await store.get_resend_product("test")
        token=await store._order_transition(order_delivery.claim,order_id,20,"manual")
        self.assertTrue(await store._order_transition(order_delivery.dispatch,order_id,token,product,product["link"]))
        store._delivery_schema_sync()
        running=await store.get_order_by_id(order_id)
        self.assertEqual((running["delivery_status"],running["sent_link"]),("dispatching","pending"))
        await store._order_transition(order_delivery.finish,order_id,token,"uncertain")
        self.assertEqual((await store.get_order_by_id(order_id))["sent_link"],"pending")

    async def test_existing_waiting_invoices_for_same_user_have_independent_tasks(self):
        started = []
        stop = asyncio.Event()

        async def poll(*args):
            started.append(args[1])
            await stop.wait()

        with patch.object(store,"_payment_tasks",{}), patch.object(store,"_payment_poll_loop", side_effect=poll):
            await asyncio.gather(
                store._start_payment_task_async(None,"a","test",20,"buyer",5000),
                store._start_payment_task_async(None,"b","test",20,"buyer",5000),
                store._start_payment_task_async(None,"a","test",20,"buyer",5000),
            )
            self.assertCountEqual(started,["a","b"])
            await store._stop_payment_task(20,"a")
            self.assertIn((20,"b"),store._payment_tasks)
            stop.set()
            await asyncio.gather(*store._payment_tasks.values())

    async def test_claim_free_pending_grace_only_for_issued_invite_and_paid_overlap(self):
        self.execute("UPDATE claim_free_config SET backup_chat=-10020,backup_join_request=TRUE WHERE id=1")
        from datetime import timedelta
        current=store.now_utc()
        await store._claim_free.call("backup_request",-10020,20,current-timedelta(minutes=34),True)
        self.assertFalse(await store._claim_free.call("has_backup_request",-10020,20))
        self.assertTrue(await store._claim_free.call("has_backup_request_at",-10020,20,current-timedelta(minutes=8)))
        await store._claim_free.call("backup_request",-10020,20,current,False)
        self.assertFalse(await store._claim_free.call("has_backup_request_at",-10020,20,current-timedelta(minutes=8)))
        cfg={"backup_join_request":True,"backup_chat":-10020}
        join=SimpleNamespace(invite_link=SimpleNamespace(name="Order-fixture",creator=SimpleNamespace(id=8)),
                             chat=SimpleNamespace(id=-10020))
        with patch.object(store._claim_free,"config",AsyncMock(return_value=cfg)):
            self.assertFalse(await store._claim_free.join_request(SimpleNamespace(chat_join_request=join),
                                                                 SimpleNamespace(bot=SimpleNamespace(id=8))))

    async def test_upgrade_from_production_source_on_separate_database(self):
        prod_root=os.environ.get("TEST_HYPER_PRODUCTION_SOURCE")
        if not prod_root:
            self.skipTest("Canonical production source fixture not supplied")
        old_dsn=self.new_database("production_schema")
        env = {
            **os.environ, "DATABASE_URL": old_dsn, "BOT_TOKEN": "123:offline",
            "ADMIN_ID": "456", "AUTOGOPAY_API_KEY": "offline",
        }
        source=subprocess.run([sys.executable,"-c", "import bot; bot.init_pool(); bot.init_db(); "
                              "bot._claim_free.migrate(); bot._blast_schema_sync(); bot._pool.closeall()"],
                              cwd=Path(prod_root),env=env,capture_output=True,text=True)
        self.assertEqual(source.returncode,0,source.stderr)
        origin_pool=store._pool
        with patch.object(store,"DATABASE_URL",old_dsn):
            store.init_pool()
            try:
                self.execute("""INSERT INTO products(paket_id,nama,harga,link) VALUES('legacy','Legacy',5000,'https://example.test/old');
                        INSERT INTO admins(user_id,added_by,added_at) VALUES(88,1,'fixture');
                        INSERT INTO settings(key,value) VALUES('premium_emoji.global.test','123');
                        INSERT INTO orders(user_id,paket_id,order_id,status,harga_dibayar,provider_transaction_id,provider_status,sent_link,delivery_status)
                        VALUES (20,'legacy','HFB-20-20261130050000-GRNT','completed',5000,'fixture-1','settlement','https://example.test/old','sent'),
                               (20,'legacy','HFB-20-20261130050000-OLDP','completed',5000,'fixture-2','settlement','pending','pending'),
                               (20,'legacy','HFB-20-20261130050000-OLDN','completed',5000,'fixture-3','settlement',NULL,'not_sent');""")
                old_products=self.execute("SELECT * FROM products ORDER BY paket_id")
                old_settings=self.execute("SELECT * FROM settings ORDER BY key")
                old_admins=self.execute("SELECT * FROM admins")
                for _ in range(2):
                    self.migrate()
                self.assertEqual(self.execute("SELECT * FROM products ORDER BY paket_id"),old_products)
                setting_rows = self.execute("SELECT * FROM settings ORDER BY key")
                marker = {'key': store.user_registry.MIGRATION_KEY, 'value': '1'}
                self.assertIn(marker, setting_rows)
                self.assertEqual([row for row in setting_rows if row != marker],
                                 [row for row in old_settings if row != marker])
                self.assertEqual(self.execute("SELECT * FROM admins"),old_admins)
                rows=self.execute("SELECT order_id,delivery_status,sent_link,payment_verified_at FROM orders ORDER BY id")
                self.assertEqual([row["delivery_status"] for row in rows],["sent","uncertain","not_sent"])
                self.assertTrue(all(row["payment_verified_at"] is None for row in rows))
                batch=await store._delivery_recovery_batch(0)
                self.assertTrue(all(row["delivery_status"]=="uncertain" for row in batch))
                self.assertEqual(rows[0]["sent_link"],"https://example.test/old")
                self.assertEqual(rows[1]["sent_link"],"pending")
            finally:
                store._pool.closeall()
                store._pool=origin_pool
