"""Telegram Mini App identity and live Account Monitor authorization."""
from collections import OrderedDict
import hashlib
import hmac
import json
import re
from time import time
from urllib.parse import parse_qsl
from uuid import UUID

from aiohttp import web

AUTH_PATH = "/internal/monitor/mini-authorize"
INIT_DATA_AGE = 3600


def telegram_identity(raw, bot_token, now):
    if not isinstance(raw, str) or not 1 <= len(raw) <= 4096:
        return None
    try:
        pairs = parse_qsl(raw, strict_parsing=True, errors="strict", max_num_fields=32, keep_blank_values=True)
        fields = dict(pairs)
        received = fields.pop("hash", "")
        if len(fields) != len(pairs) - 1 or not re.fullmatch(r"[0-9a-f]{64}", received):
            return None
        check = "\n".join(f"{key}={value}" for key, value in sorted(fields.items()))
        secret = hmac.digest(b"WebAppData", bot_token.encode(), "sha256")
        calculated = hmac.new(secret, check.encode(), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(calculated, received):
            return None
        date = int(fields["auth_date"])
        if not -30 <= now - date <= INIT_DATA_AGE:
            return None
        user = json.loads(fields["user"])
        actor = user.get("id") if isinstance(user, dict) else None
        if type(actor) is not int or not 0 < actor < 2 ** 52 or user.get("is_bot") is True:
            return None
        return actor, date + INIT_DATA_AGE
    except (ValueError, KeyError):
        return None


def signed_request(secret, headers, body, now):
    stamp = headers.get("X-Monitor-Time", "")
    nonce = headers.get("X-Monitor-Nonce", "")
    supplied = headers.get("X-Monitor-Signature", "")
    if not re.fullmatch(r"[0-9]{10}", stamp) or abs(now - int(stamp)) > 30:
        return False
    if not re.fullmatch(r"[0-9a-f]{64}", supplied):
        return False
    try:
        if str(UUID(nonce)) != nonce:
            return False
    except ValueError:
        return False
    digest = hashlib.sha256(body).hexdigest()
    message = f"POST\n{AUTH_PATH}\n{stamp}\n{nonce}\n{digest}".encode()
    return hmac.compare_digest(hmac.new(secret, message, hashlib.sha256).hexdigest(), supplied)


def create_authorizer(bot_token, api_key, owner, lookup_grant):
    used_nonces = OrderedDict()

    async def authorize(request):
        def respond(body, status=200):
            return web.json_response(body, status=status, headers={"Cache-Control": "no-store"})

        if request.content_type != "application/json" or request.content_length is None or request.content_length > 8192:
            return respond({}, 400)
        body = await request.read()
        now = int(time())
        if not signed_request(api_key, request.headers, body, now):
            return respond({}, 401)
        nonce = request.headers["X-Monitor-Nonce"]
        while used_nonces and next(iter(used_nonces.values())) <= now:
            used_nonces.popitem(last=False)
        if nonce in used_nonces:
            return respond({}, 401)
        if len(used_nonces) >= 2048:
            return respond({}, 503)
        # Retain the nonce through the timestamp acceptance window, including clock skew.
        used_nonces[nonce] = now + 61
        try:
            data = json.loads(body)
        except (ValueError, UnicodeError):
            return respond({}, 400)
        identity = telegram_identity(data.get("init_data"), bot_token, now) if isinstance(data, dict) else None
        if identity is None:
            return respond({}, 401)
        user, expires = identity
        if user == owner:
            return respond({"id": user, "role": "owner", "expires": expires})
        try:
            grant = await lookup_grant(user)
        except Exception:
            return respond({}, 503)
        if not grant:
            return respond({}, 403)
        return respond({"id": user, "role": "super_admin", "grant": grant, "expires": expires})
    return authorize
