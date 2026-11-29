import hashlib
import hmac
import json
import time
import unittest
from contextlib import nullcontext
from types import SimpleNamespace
from urllib.parse import urlencode
from uuid import uuid4
from unittest.mock import AsyncMock

from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from account_health_monitor import AccountMonitorPanel
from monitor_mini_auth import AUTH_PATH, create_authorizer, telegram_identity

TOKEN = "55:fixture"
KEY = b"fixture-shared-key-for-test-only"


def telegram_init(user, date=None, **fields):
    fields = {"user": json.dumps({"id": user}), "auth_date": str(int(time.time()) if date is None else date), **fields}
    secret = hmac.digest(b"WebAppData", TOKEN.encode(), "sha256")
    check = "\n".join(f"{key}={value}" for key, value in sorted(fields.items()))
    return urlencode({**fields, "hash": hmac.new(secret, check.encode(), hashlib.sha256).hexdigest()})


def signed_request(body):
    stamp, nonce = str(int(time.time())), str(uuid4())
    signed = f"POST\n{AUTH_PATH}\n{stamp}\n{nonce}\n{hashlib.sha256(body).hexdigest()}".encode()
    return {"Content-Type": "application/json", "X-Monitor-Time": stamp, "X-Monitor-Nonce": nonce,
            "X-Monitor-Signature": hmac.new(KEY, signed, hashlib.sha256).hexdigest()}


class MiniAuthorizationTests(unittest.IsolatedAsyncioTestCase):
    async def test_signed_telegram_identity_and_live_roles(self):
        grants = {202: "a" * 32}

        async def grant(user):
            return grants.get(user)

        app = web.Application()
        app.router.add_post(AUTH_PATH, create_authorizer(TOKEN, KEY, 101, grant))
        async with TestClient(TestServer(app)) as client:
            async def check(raw, valid_signature=True):
                body = json.dumps({"init_data": raw, "id": 101}).encode()
                headers = signed_request(body) if valid_signature else {"Content-Type": "application/json"}
                return await client.post(AUTH_PATH, headers=headers, data=body)

            body = json.dumps({"init_data": telegram_init(101)}).encode()
            headers = signed_request(body)
            owner = await client.post(AUTH_PATH, headers=headers, data=body)
            self.assertEqual((await owner.json())["role"], "owner")
            replay = await client.post(AUTH_PATH, headers=headers, data=body)
            self.assertEqual(replay.status, 401)
            super_admin = telegram_init(202)
            self.assertEqual((await (await check(super_admin)).json())["role"], "super_admin")
            self.assertEqual((await check(telegram_init(303))).status, 403)
            self.assertEqual((await check(telegram_init(101), False)).status, 401)
            grants.clear()
            self.assertEqual((await check(super_admin)).status, 403)

    def test_malformed_expired_future_and_tampered_init_data(self):
        now = int(time.time())
        raw = telegram_init(101, now)
        self.assertEqual(telegram_identity(raw, TOKEN, now), (101, now + 3600))
        for bad in (raw + "&user=bad", raw.replace("101", "102"), telegram_init(101, now-3601),
                    telegram_init(101, now+65), telegram_init(True, now), "auth_date=0"):
            self.assertIsNone(telegram_identity(bad, TOKEN, now))
        self.assertIsNone(telegram_identity(raw, "55:wrong", now))

    async def test_launch_private_and_notice_deep_link(self):
        grant = AsyncMock(side_effect=lambda uid: "allowed" if uid == 202 else None)
        panel = AccountMonitorPanel(101, SimpleNamespace(url="https://monitor.example/v1/admin"),
                                    lambda _: nullcontext(), AsyncMock(), lambda _: {}, lookup_grant=grant)
        panel.mini_app = True
        query = SimpleNamespace(edit_message_text=AsyncMock())
        update = SimpleNamespace(callback_query=query, effective_user=SimpleNamespace(id=202),
                                 effective_chat=SimpleNamespace(id=-1, type="group"))
        await panel.launch_mini_app(update, None)
        query.edit_message_text.assert_not_called()
        update.effective_chat = SimpleNamespace(id=202, type="private")
        await panel.launch_mini_app(update, None)
        self.assertEqual(query.edit_message_text.await_args.kwargs["reply_markup"].inline_keyboard[0][0].web_app.url,
                         "https://monitor.example/monitor/")
        bot = SimpleNamespace(send_message=AsyncMock())
        await panel.send(bot, "Fixture", peer_id=33)
        self.assertEqual(bot.send_message.await_args.args[0], 101)
        self.assertEqual(bot.send_message.await_args.kwargs["reply_markup"].inline_keyboard[0][0].web_app.url,
                         "https://monitor.example/monitor/?view=peer&id=33")
