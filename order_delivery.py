"""Durable payment and Telegram delivery transitions for Hyper Store."""
import uuid

SCHEMA = """
ALTER TABLE orders ADD COLUMN IF NOT EXISTS payment_verified_at TIMESTAMPTZ;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS delivery_token TEXT;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS delivery_updated_at TIMESTAMPTZ;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS delivery_candidate TEXT;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS delivery_review_notified BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS delivery_hold_notified BOOLEAN NOT NULL DEFAULT FALSE;
UPDATE orders SET delivery_status='uncertain', delivery_error='Hasil pengiriman lama belum terkonfirmasi'
WHERE status='completed' AND (delivery_status='pending' OR sent_link='pending')
  AND COALESCE(delivery_status,'not_sent') NOT IN ('dispatching','uncertain','sent');
"""

GRANTED = "(COALESCE(delivery_status, '')='sent' OR COALESCE(sent_link, '') NOT IN ('', 'pending'))"


def reconcile_invoice(cursor, order_id, transaction_id, state, provider_status):
    if state not in {'expired', 'cancelled', 'payment_review'}:
        raise ValueError("Invalid payment reconciliation transition")
    cursor.execute(
        """UPDATE orders SET status=%s, provider_status=COALESCE(%s, provider_status)
           WHERE order_id=%s AND provider_transaction_id IS NOT DISTINCT FROM %s
             AND payment_verified_at IS NULL
             AND status IN ('waiting','payment_review') AND status<>%s
           RETURNING *""",
        (state, provider_status, order_id, transaction_id, state),
    )
    return cursor.fetchone()


def settle(cursor, order_id, amount, provider_status):
    cursor.execute(
        """UPDATE orders SET payment_verified_at=NOW(), provider_status=%s,
                  status=CASE WHEN status IN ('waiting','pending','expired','payment_review') THEN 'completed' ELSE status END
           WHERE order_id=%s AND harga_dibayar=%s AND harga_dibayar>0
             AND provider_transaction_id IS NOT NULL AND payment_verified_at IS NULL
             AND status<>'completed'
           RETURNING *""",
        (provider_status, order_id, amount),
    )
    return cursor.fetchone()


def complete_reviewed_payment(cursor, order_id):
    cursor.execute(
        """UPDATE orders SET status='completed'
           WHERE order_id=%s AND status IN ('cancelled','rejected')
             AND payment_verified_at IS NOT NULL AND provider_transaction_id IS NOT NULL
           RETURNING *""",
        (order_id,),
    )
    return cursor.fetchone()


def claim(cursor, order_id, user_id, mode):
    token = uuid.uuid4().hex
    cursor.execute(
        f"""UPDATE orders SET delivery_status='preparing', delivery_error=NULL,
                   delivery_token=%s, delivery_updated_at=NOW(), delivery_candidate=NULL,
                   delivery_review_notified=FALSE
            WHERE order_id=%s AND user_id=%s AND status='completed'
              AND (
                (COALESCE(delivery_status, 'not_sent') IN ('not_sent', 'held', 'failed')
                    AND (%s <> 'automatic' OR NOT {GRANTED}))
                OR (%s='resend' AND {GRANTED} AND COALESCE(delivery_status, 'sent') NOT IN
                    ('preparing', 'dispatching', 'uncertain', 'pending')
                    AND COALESCE(delivery_updated_at, '-infinity') < NOW() - INTERVAL '10 seconds')
                OR (delivery_status='preparing' AND delivery_updated_at < NOW() - INTERVAL '3 minutes')
              )
              AND (%s='resend' OR NOT {GRANTED})
              AND (%s <> 'automatic' OR COALESCE(delivery_status, '') <> 'failed')
            RETURNING delivery_token""",
        (token, order_id, user_id, mode, mode, mode, mode),
    )
    return token if cursor.fetchone() else None


def dispatch(cursor, order_id, token, product, link):
    cursor.execute(
        """UPDATE orders o SET delivery_status='dispatching', delivery_candidate=%s, delivery_updated_at=NOW(),
                   sent_link=COALESCE(NULLIF(o.sent_link,''),'pending')
           FROM products p
           WHERE o.order_id=%s AND o.delivery_token=%s AND o.delivery_status='preparing'
             AND p.paket_id=o.paket_id AND p.group_chat_id IS NOT DISTINCT FROM %s
             AND p.link IS NOT DISTINCT FROM %s AND p.requires_paket_ids IS NOT DISTINCT FROM %s""",
        (link, order_id, token, product.get("group_chat_id"), product.get("link"),
         product.get("requires_paket_ids")),
    )
    return cursor.rowcount == 1


def finish(cursor, order_id, token, status, *, error=None, message_id=None):
    cursor.execute(
        """UPDATE orders SET delivery_status=%s, delivery_error=%s,
                  sent_link=CASE WHEN %s='sent' THEN delivery_candidate
                                 WHEN %s='uncertain' THEN sent_link
                                 ELSE NULLIF(sent_link,'pending') END,
                  buyer_msg_id=COALESCE(%s, buyer_msg_id),
                  delivery_candidate=CASE WHEN %s='uncertain' THEN delivery_candidate ELSE NULL END,
                  delivery_updated_at=NOW(),
                  delivery_token=NULL
           WHERE order_id=%s AND delivery_token=%s AND delivery_status IN ('preparing','dispatching')""",
        (status, error, status, status, message_id, status, order_id, token),
    )
    return cursor.rowcount == 1


def stale_dispatches(cursor):
    cursor.execute(
        """UPDATE orders SET delivery_status='uncertain', delivery_token=NULL,
                  delivery_error='Hasil pengiriman belum terkonfirmasi setelah restart atau timeout'
           WHERE status='completed' AND delivery_status='dispatching'
             AND delivery_updated_at < NOW() - INTERVAL '3 minutes'"""
    )


def claim_hold_notice(cursor, order_id, token):
    cursor.execute(
        """UPDATE orders SET delivery_hold_notified=TRUE
           WHERE order_id=%s AND delivery_token=%s AND delivery_status='preparing' AND NOT delivery_hold_notified""",
        (order_id, token),
    )
    return cursor.rowcount == 1


def mark_review_notified(cursor, order_id):
    cursor.execute(
        """UPDATE orders SET delivery_review_notified=TRUE
           WHERE order_id=%s AND delivery_status='uncertain' AND NOT delivery_review_notified""",
        (order_id,),
    )
    return cursor.rowcount == 1


def reconcile(cursor, order_id, received):
    cursor.execute(
        """UPDATE orders SET delivery_status=CASE WHEN %s THEN 'sent' ELSE 'failed' END,
                  sent_link=CASE WHEN %s THEN COALESCE(delivery_candidate, NULLIF(sent_link, 'pending'))
                                 ELSE NULLIF(sent_link, 'pending') END,
                  delivery_error=NULL, delivery_candidate=NULL, delivery_updated_at=NOW()
           WHERE order_id=%s AND status='completed' AND delivery_status='uncertain'""",
        (received, received, order_id),
    )
    return cursor.rowcount == 1
