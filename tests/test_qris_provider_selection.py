"""Offline regression tests for QRIS routing; no credentials or network."""
import ast
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, call


class QrisProviderSelectionTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        source = Path(__file__).resolve().parents[1] / 'bot.py'
        tree = ast.parse(source.read_text(encoding='utf-8'))
        names = {'_GATEWAY_LABELS', '_QRIS_PROVIDER_KEY', '_QRIS_PROVIDER_MODES'}
        funcs = {'_get_qris_provider_mode', 'create_transaction_qris', 'get_transaction_detail'}
        nodes = [n for n in tree.body if
                 (isinstance(n, ast.Assign) and any(isinstance(t, ast.Name) and t.id in names for t in n.targets))
                 or (isinstance(n, ast.AsyncFunctionDef) and n.name in funcs)]
        self.env = dict(SHOPEEPAY_FALLBACK_ENABLED=True,
                        _create_gateway_qr=AsyncMock(), _gateway_notice=Mock(),
                        _gateway_create_circuits={p: SimpleNamespace(degraded=False) for p in ('gopay', 'shopeepay')},
                        get_setting=AsyncMock(return_value='auto'), get_order_by_id=AsyncMock(),
                        _autogopay_get_status=AsyncMock(), _autogopay_get_shopeepay_status=AsyncMock(),
                        update_order_provider_status=AsyncMock())
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(source), 'exec'), self.env)
        self.create = self.env['create_transaction_qris']
        self.gateway = self.env['_create_gateway_qr']
        self.prepare = AsyncMock()

    async def test_manual_uses_only_selected_provider(self):
        for provider in ('gopay', 'shopeepay'):
            self.gateway.reset_mock()
            self.gateway.return_value = ({'payment_provider': provider}, 'ok')
            self.assertEqual(await self.create(1000, self.prepare, mode=provider), self.gateway.return_value)
            self.gateway.assert_awaited_once_with(provider, 1000, self.prepare)

    async def test_manual_no_fallback_when_unavailable(self):
        for provider in ('gopay', 'shopeepay'):
            for outcome in ('definitive', 'circuit'):
                self.gateway.reset_mock()
                self.gateway.return_value = (None, outcome)
                self.assertEqual(await self.create(1000, self.prepare, mode=provider), (None, 'unavailable'))
                self.gateway.assert_awaited_once_with(provider, 1000, self.prepare)

    async def test_auto_safe_fallback(self):
        invoice = {'payment_provider': 'shopeepay'}
        self.gateway.side_effect = [(None, 'definitive'), (invoice, 'ok')]
        self.assertEqual(await self.create(1000, self.prepare), (invoice, 'ok'))
        self.assertEqual(self.gateway.await_args_list, [call('gopay', 1000, self.prepare), call('shopeepay', 1000, self.prepare)])

    async def test_auto_fallback_disabled(self):
        self.env['SHOPEEPAY_FALLBACK_ENABLED'] = False
        self.gateway.return_value = (None, 'circuit')
        self.assertEqual(await self.create(1000, self.prepare), (None, 'unavailable'))
        self.gateway.assert_awaited_once_with('gopay', 1000, self.prepare)

    async def test_never_failover_on_ambiguous_or_blocked_order(self):
        for mode in ('auto', 'gopay', 'shopeepay'):
            for outcome in ('uncertain', 'existing', 'maintenance'):
                self.gateway.reset_mock()
                self.gateway.return_value = (None, outcome)
                self.assertEqual(await self.create(1000, self.prepare, mode=mode), (None, outcome))
                self.gateway.assert_awaited_once()

    async def test_invalid_mode_rejected(self):
        with self.assertRaises(ValueError):
            await self.create(1000, self.prepare, mode='invalid')
        self.gateway.assert_not_awaited()

    async def test_persisted_mode_read_and_default(self):
        getter = self.env['_get_qris_provider_mode']
        for stored, expected in [('gopay', 'gopay'), ('shopeepay', 'shopeepay'), ('auto', 'auto'), (None, 'auto'), ('bad', 'auto')]:
            self.env['get_setting'].return_value = stored
            self.assertEqual(await getter(), expected)
        self.env['get_setting'].assert_awaited_with('qris_provider_mode', 'auto')

    async def test_pending_order_uses_original_provider(self):
        self.env['get_setting'].return_value = 'shopeepay'
        self.env['get_order_by_id'].return_value = {'payment_provider': 'gopay', 'provider_transaction_id': 'old-id'}
        self.env['_autogopay_get_status'].return_value = {'provider_status': 'paid'}
        await self.env['get_transaction_detail']('order', 1000)
        self.env['_autogopay_get_status'].assert_awaited_once_with('old-id', 1000)
        self.env['_autogopay_get_shopeepay_status'].assert_not_awaited()
        self.env['get_setting'].assert_not_awaited()
