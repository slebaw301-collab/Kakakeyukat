"""Classify authenticated QRIS status replies without inferring settlement."""
import re

GATEWAY_STATES = {
    'pending': 'waiting', 'waiting': 'waiting',
    'settlement': 'completed', 'success': 'completed', 'paid': 'completed',
    'expire': 'expired', 'expired': 'expired',
    'cancel': 'cancelled', 'cancelled': 'cancelled', 'canceled': 'cancelled',
    'not_found': 'not_found', 'transaction_not_found': 'not_found',
    'order_not_found': 'not_found',
}
TERMINAL_UNPAID = frozenset({'expired', 'cancelled'})
_BUSINESS_ERRORS = {
    'transaction_expired': 'expired', 'order_expired': 'expired',
    'transaction_cancelled': 'cancelled', 'transaction_canceled': 'cancelled',
    'order_cancelled': 'cancelled', 'order_canceled': 'cancelled',
    'transaction_not_found': 'not_found', 'order_not_found': 'not_found',
}


def _error_token(value):
    return re.sub(r'[\s-]+', '_', str(value or '').strip().lower())


def classify_status(http_status, reply, data, provider):
    """Return (order state, observation category). Unknown replies fail closed."""
    if reply.get('_invalid_json'):
        return None, 'invalid_response'
    if http_status in (401, 403):
        return None, 'authorization'
    if http_status == 429:
        return None, 'rate_limited'
    if http_status >= 500:
        return None, 'upstream'
    raw = str(data.get('transaction_status') or data.get('status') or '').strip().lower()
    state = GATEWAY_STATES.get(raw)
    if provider == 'shopeepay':
        paid = data.get('paid')
        order_status = str(data.get('order_status'))
        positive = paid is True or order_status == '1'
        negative = paid is False or order_status == '2'
        if (positive and negative) or (negative and state == 'completed'):
            return None, 'conflicting_status'
        if positive:
            if state not in (None, 'completed') or (raw and state is None):
                return None, 'conflicting_status'
            state = 'completed'
        elif state is None and not raw and negative:
            state = 'waiting'

    if reply.get('success') is False and http_status in (200, 400, 404, 410):
        evidence = {
            _BUSINESS_ERRORS[token]
            for value in (reply.get('error_code'), reply.get('code'), reply.get('message'))
            if (token := _error_token(value)) in _BUSINESS_ERRORS
        }
        if len(evidence) == 1:
            business = evidence.pop()
            if state in (None, business) and (
                business == 'not_found' or (http_status in (200, 410) and state == business)
            ):
                return business, 'known'
        return None, 'unconfirmed'
    if 200 <= http_status < 300 and state is not None:
        return state, 'known'
    return None, 'unconfirmed'
