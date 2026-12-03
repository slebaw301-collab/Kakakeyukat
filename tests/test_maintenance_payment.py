import asyncio
import unittest
from contextlib import AsyncExitStack
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch

from aiohttp import ClientSession, web

from gateway_health import GatewayCircuit
from test_premium_emoji import store


class MaintenanceDispatchTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        cache = patch.object(store, '_settings_cache', {})
        cache.start()
        self.addCleanup(cache.stop)

    async def test_buyer_updates_are_stopped_before_any_early_ack_or_render(self):
        processor = store.PerChatUpdateProcessor(8)
        user = NS(id=32)
        chat = NS(id=user.id, type='private')
        executed = AsyncMock()
        with patch.object(store, 'is_maintenance', AsyncMock(return_value=True)), \
             patch.object(store, 'is_admin', AsyncMock(return_value=False)), \
             patch.object(store, 'get_setting', AsyncMock(side_effect=lambda key, default: default)), \
             patch.object(store, '_schedule_navigation_ack') as early_ack:
            for data in ('buy', 'buy|4', 'pilih_basic', 'confirm_buy_basic', 'buyer_how',
                         'buyer_history', 'resend_menu', 'cf_verify', 'cancel_order',
                         'ganti_paket_exec|basic', 'am:open', 'legacy_unregistered'):
                query = NS(id=data, data=data, answer=AsyncMock(), message=NS(message_id=1),
                           edit_message_text=AsyncMock())
                update = NS(callback_query=query, effective_user=user, effective_chat=chat)
                await processor.do_process_update(update, executed())
                query.answer.assert_awaited_once_with(text=store._MAINTENANCE_TOAST,
                                                     show_alert=False, cache_time=0)
                query.edit_message_text.assert_not_called()
            for text in ('/start', '/start claim_free', '/start another_link', '/help',
                         '/riwayat', '/resend', 'pesan buyer'):
                message = NS(text=text, reply_text=AsyncMock())
                update = NS(message=message, effective_user=user, effective_chat=chat)
                await processor.do_process_update(update, executed())
                message.reply_text.assert_awaited_once_with(store._MAINTENANCE_MESSAGE, parse_mode=None)
            early_ack.assert_not_called()
            executed.assert_not_awaited()
            self.assertEqual(processor._chat_locks, {})

    async def test_guard_skips_internal_updates_and_nonprivate_messages(self):
        with patch.object(store, 'is_maintenance', AsyncMock(return_value=True)) as state:
            for update in (NS(chat_join_request=NS()), NS(chat_member=NS()), NS(my_chat_member=NS()),
                           NS(message=NS(), effective_user=NS(id=32), effective_chat=NS(id=-33, type='group'))):
                self.assertFalse(await store._intercept_maintenance(update))
            state.assert_not_awaited()

    async def test_group_start_cannot_bypass_and_other_bot_commands_are_ignored(self):
        message = NS(text='/start@fixture claim_free', reply_text=AsyncMock(),
                     entities=[NS(type=store.MessageEntity.BOT_COMMAND, offset=0)],
                     get_bot=lambda: NS(username='Fixture'))
        update = NS(message=message, effective_user=NS(id=32), effective_chat=NS(id=-42, type='group'))
        with patch.object(store, 'is_maintenance', AsyncMock(return_value=True)), \
             patch.object(store, 'is_admin', AsyncMock(return_value=False)), \
             patch.object(store, 'get_setting', AsyncMock(return_value=store._MAINTENANCE_MESSAGE)):
            self.assertTrue(await store._intercept_maintenance(update))
            message.text = '/start@someoneelse'
            self.assertFalse(await store._intercept_maintenance(update))
            message.reply_text.assert_awaited_once()

    async def test_fallback_dispatch_handler_stops_other_handler_groups(self):
        with patch.object(store, '_intercept_maintenance', AsyncMock(return_value=True)):
            with self.assertRaises(store.ApplicationHandlerStop):
                await store._maintenance_dispatch_guard(NS(), NS())


class GatewayTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.gopay = '/qris/generate'
        self.shopee = '/shopeepay/qris/create'
        self.calls = []
        self.behavior = {}
        self.clock = 0
        self.bot = AsyncMock()
        self.notes = AsyncMock()
        self.started = asyncio.Event()
        self.release = asyncio.Event()

        app = web.Application()
        app.router.add_route('*', '/{tail:.*}', self.response)
        async with AsyncExitStack() as stack:
            runner = web.AppRunner(app)
            await runner.setup()
            stack.push_async_callback(runner.cleanup)
            site = web.TCPSite(runner, '127.0.0.1', 0)
            await site.start()
            session = await stack.enter_async_context(ClientSession())
            patcher = patch.multiple(
                store, AUTOGOPAY_BASE_URL=f'http://127.0.0.1:{runner.addresses[0][1]}',
                AUTOGOPAY_HTTP_TIMEOUT=0.25, AUTOGOPAY_API_KEY='fixture',
                SHOPEEPAY_FALLBACK_ENABLED=True, _current_bot=self.bot,
                _gateway_create_circuits={key: GatewayCircuit(2, 5) for key in ('gopay', 'shopeepay')},
                _gateway_status_circuits={key: GatewayCircuit(2, 5, 1) for key in ('gopay', 'shopeepay')},
                _gateway_observations={}, _gateway_notices={},
                _autogopay_request_semaphore=asyncio.Semaphore(2),
                get_http_session=AsyncMock(return_value=session), kirim_notif=self.notes,
            )
            stack.enter_context(patcher)
            elapsed = NS(monotonic=lambda: self.clock, perf_counter_ns=store._time.perf_counter_ns)
            stack.enter_context(patch.object(store, '_time', elapsed))
            self.addAsyncCleanup(stack.pop_all().aclose)

    async def response(self, request):
        path = request.path
        body = await request.json() if request.method == "POST" else dict(request.query)
        self.calls.append((path, body))
        behavior = self.behavior.get(path, 'ok')
        if behavior in ('pause', 'timeout'):
            self.started.set()
            if behavior == 'pause':
                await self.release.wait()
            else:
                await asyncio.sleep(0.5)
        if behavior == 'invalid':
            return web.Response(status=200, text='upstream proxy document')
        if behavior == 'unavailable':
            return web.json_response({'success':False}, status=503)
        if behavior == 'rejected':
            return web.json_response({'success':False}, status=400)
        if path == '/qris/cancel':
            if behavior == '412':
                return web.json_response({'success': False}, status=412)
            if behavior == 'denied':
                return web.json_response({'success': False})
            return web.json_response({'success': True})
        if path == '/qris/status':
            reference = body['transaction_id']
            if behavior == 'expired':
                return web.json_response({'success': False, 'message': 'Transaction expired',
                    'data': {'transaction_id': reference, 'transaction_status': 'expire'}})
            if behavior == 'wrong_id':
                reference = 'unrelated'
            if behavior == 'not_found':
                return web.json_response({'success': False, 'message': 'Transaction not found'})
            return web.json_response({'success': True, 'data': {
                'transaction_id': reference, 'transaction_status': 'settlement', 'amount': 5000}})
        if path == '/shopeepay/qris/status':
            return web.json_response({'success': True, 'data': {
                'order_sn': body['order_sn'], 'paid': True,
                'order_status': 1, 'amount': 4000 if behavior == 'wrong_amount' else 5000}})
        item = {'amount': body['amount']}
        item['order_sn' if path == self.shopee else 'transaction_id'] = f'fixture-{len(self.calls)}'
        if behavior != 'partial':
            item['qr_string'] = 'qris-fixture'
        return web.json_response({'success':True,'data':item})

    async def create(self, prepare=None):
        return await store.create_transaction_qris(5000, prepare or AsyncMock(return_value=None))

    async def test_cancel_transport_failure_does_not_claim_final_status(self):
        lookup = AsyncMock(return_value={"provider_transaction_id": "fixture-cancel", "status": "cancelled"})
        with patch.object(store, "get_order_by_id", lookup), \
             patch.object(store, "update_order_provider_status", AsyncMock()) as update_status:
            for behavior in ("412", "denied", "timeout"):
                self.behavior["/qris/cancel"] = behavior
                self.assertIsNone(await store.cancel_transaction("test-cancel"))
            self.behavior["/qris/cancel"] = "ok"
            self.assertEqual(await store.cancel_transaction("test-cancel"), {"success": True})
            lookup.return_value["payment_provider"] = "shopeepay"
            self.assertIsNone(await store.cancel_transaction("test-cancel"))
            self.assertEqual(len(self.calls), 4)
            update_status.assert_not_awaited()

    async def test_authenticated_status_binds_outcomes_to_requested_invoice(self):
        self.behavior['/qris/status'] = 'expired'
        result = await store._autogopay_get_status('fixture-go', 5000)
        self.assertEqual((result['status'], result['provider_transaction_id']), ('expired', 'fixture-go'))
        self.behavior['/qris/status'] = 'wrong_id'
        self.assertIsNone(await store._autogopay_get_status('fixture-go', 5000))
        self.behavior['/qris/status'] = 'not_found'
        result = await store._autogopay_get_status('fixture-go', 5000)
        self.assertEqual(result['status'], 'not_found')
        result = await store._autogopay_get_shopeepay_status('fixture-shopee', 5000)
        self.assertEqual((result['status'], result['amount']), ('completed', 5000))
        self.behavior['/shopeepay/qris/status'] = 'wrong_amount'
        self.assertIsNone(await store._autogopay_get_shopeepay_status('fixture-shopee', 5000))

    async def test_primary_normal_and_definitive_rejection_only(self):
        result, outcome = await self.create()
        self.assertEqual((result['payment_provider'], outcome), ('gopay', 'ok'))
        self.behavior[self.gopay] = 'rejected'
        prepare = AsyncMock(return_value=None)
        result, outcome = await self.create(prepare)
        self.assertEqual((result['payment_provider'], outcome), ('shopeepay', 'ok'))
        self.assertEqual([call.args for call in prepare.await_args_list], [('gopay',), ('shopeepay',)])
        self.assertEqual([body for _, body in self.calls], [{'amount':5000}]*3)

    async def test_timeout_malformed_and_partial_do_not_fallback_same_invoice(self):
        self.behavior[self.gopay] = 'timeout'
        self.assertEqual(await self.create(), (None, 'uncertain'))
        self.behavior[self.gopay] = 'invalid'
        self.assertEqual(await self.create(), (None, 'uncertain'))
        self.assertEqual([route for route, _ in self.calls], [self.gopay, self.gopay])
        self.clock += 5
        self.behavior[self.gopay] = 'partial'
        invoice, outcome = await self.create()
        self.assertEqual(outcome, 'uncertain')
        self.assertEqual(invoice['qr_string'], '')
        self.assertTrue(invoice['provider_transaction_id'])
        self.assertEqual(self.calls[-1][0], self.gopay)

    async def test_concurrent_recovery_is_one_probe_per_cooldown(self):
        self.behavior[self.gopay] = 'unavailable'
        self.assertEqual(await self.create(), (None, 'uncertain'))
        self.assertEqual(await self.create(), (None, 'uncertain'))
        self.clock = 5
        self.behavior[self.gopay] = 'pause'
        probe = asyncio.create_task(self.create())
        await self.started.wait()
        alternatives = await asyncio.gather(*(self.create() for _ in range(6)))
        self.release.set()
        self.assertTrue(all(item[0]['payment_provider'] == 'shopeepay' for item in alternatives))
        self.assertEqual((await probe)[0]['payment_provider'], 'gopay')
        self.assertTrue(store._autogopay_circuit_is_open())
        self.assertEqual(sum(route == self.gopay for route, _ in self.calls), 3)
        self.clock = 10
        self.behavior[self.gopay] = 'ok'
        self.assertEqual((await self.create())[0]['payment_provider'], 'gopay')
        self.assertFalse(store._autogopay_circuit_is_open())
        self.assertEqual((await self.create())[0]['payment_provider'], 'gopay')
        await asyncio.sleep(0)
        self.assertEqual(self.notes.await_count, 3)

    async def test_both_down_fast_unavailable_and_existing_settlement_keeps_working(self):
        self.behavior.update({self.gopay: 'unavailable', self.shopee: 'unavailable'})
        for _ in range(4):
            self.assertEqual(await self.create(), (None, 'uncertain'))
        self.assertTrue(store._autogopay_circuit_is_open())
        self.assertEqual((await store._autogopay_get_status('existing-gopay', 5000))['status'], 'completed')
        calls = len(self.calls)
        for _ in range(5):
            self.assertEqual(await self.create(), (None, 'unavailable'))
        self.assertEqual(len(self.calls), calls)
        await asyncio.sleep(0)
        self.assertEqual(sum('Seluruh gateway' in call.args[1] for call in self.notes.await_args_list), 1)

    async def test_late_health_result_cannot_reopen_old_generation(self):
        breaker = GatewayCircuit(2, 5)
        leases = [breaker.begin(0) for _ in range(3)]
        breaker.finish(leases[0], False, 0)
        breaker.finish(leases[1], False, 0)
        breaker.finish(leases[2], True, 1)
        self.assertTrue(breaker.degraded)
        self.assertIsNone(breaker.begin(1))
        probe = breaker.begin(5)
        breaker.finish(probe, False, 5)
        self.assertTrue(breaker.blocked(14))
        self.assertFalse(breaker.blocked(15))
