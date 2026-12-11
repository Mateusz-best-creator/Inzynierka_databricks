"""Generates synthetic user browsing sessions and clickstream event logs.

Simulates sessions tied to completed orders and general sessions. Combined with event-level clickstream data,
simulating each user's action on the website, including page views, product views, searches, cart additions/removals, and purchases.
"""

from datetime import datetime, timedelta
import random
import config
import utils

DEVICE_TYPES = ["Desktop", "Mobile", "Tablet"]
BROWSERS = ["Chrome", "Safari", "Firefox", "Edge", "Opera"]
TRAFFIC_SOURCES = ["Google", "Direct", "Facebook", "Newsletter", "Twitter"]
SESSION_ARCHETYPES = ["bounce", "brief", "cart_abandonment", "extended_research"]
SESSION_WEIGHTS = [20, 30, 30, 20]


def append_event(
    clickstream_table: list[dict],
    event_counter: int,
    session_id: str,
    user_id: str,
    product_id: str,
    event_time: datetime,
    event_type: str,
) -> int:
    """Appends a single clickstream event record and increments the event counter.

    Args:
        clickstream_table: List collecting generated clickstream event rows.
        event_counter: Integer used to count event_id.
        session_id: Session identifier.
        user_id: User identifier associated with the session.
        product_id: Target product identifier, or empty string for non-product events.
        event_time: Timestamp when the event occurred.
        event_type: Action type (for example page_view, add_to_cart, or purchase).

    Returns:
        Incremented event counter value.
    """
    clickstream_table.append(
        {
            "session_id": session_id,
            "user_id": user_id,
            "event_id": f"EVT-{str(event_counter).zfill(12)}",
            "product_id": product_id,
            "event_time": event_time,
            "event_type": event_type,
        }
    )
    return event_counter + 1


def append_event_sequence(
    clickstream_table: list[dict],
    event_counter: int,
    session_id: str,
    user_id: str,
    session_start: datetime,
    session_end: datetime,
    events: list[tuple[str, str]],
    min_step_seconds: int,
    max_step_seconds: int,
) -> int:
    """Appends a timed sequence of clickstream events bounded by session_end.

    Args:
        clickstream_table: List collecting generated clickstream event rows.
        event_counter: Current sequential event counter.
        session_id: Parent session identifier.
        user_id: User identifier associated with the session.
        session_start: Start timestamp of the session.
        session_end: End timestamp of the session.
        events: Ordered list of (event_type, product_id) pairs.
        min_step_seconds: Minimum seconds elapsed between consecutive events.
        max_step_seconds: Maximum seconds elapsed between consecutive events.

    Returns:
        Updated event counter after appending the sequence.
    """
    current_time = session_start
    for event_type, product_id in events:
        if current_time > session_end:
            break
        event_counter = append_event(
            clickstream_table,
            event_counter,
            session_id,
            user_id,
            product_id,
            current_time,
            event_type,
        )
        current_time += timedelta(
            seconds=random.randint(min_step_seconds, max_step_seconds)
        )
    return event_counter


def generate_sessions_and_clickstreams(
    users_table: list[dict],
    product_catalog: list[dict],
    order_purchase_meta: list[dict],
) -> tuple[list[dict], list[dict], list[dict]]:
    """Generates chronological orders, sessions, and clickstream event tables.

    Builds one session per order in order_purchase_meta and non-converting sessions across four
    behavioral archetypes, then sorts all sessions chronologically and returns
    their detailed clickstream events and session information.

    Args:
        users_table: List of user records.
        product_catalog: List of product catalog records.
        order_purchase_meta: List of order metadata dictionaries containing order_id, user_id, created_at, has_discount, and purchased items.

    Returns:
        Tuple of (orders_table, sessions_table, clickstream_table).
    """
    raw_sessions = []

    user_ids = [user["user_id"] for user in users_table]
    unique_product_ids = list({product["product_id"] for product in product_catalog})

    for order in order_purchase_meta:
        created_at = order["created_at"]
        duration_seconds = random.choices(
            [
                random.randint(45, 59),
                random.randint(65, 295),
                random.randint(305, 1500),
            ],
            weights=[10, 45, 45],
        )[0]
        session_start = created_at - timedelta(seconds=duration_seconds)

        raw_sessions.append(
            {
                "type": "purchase",
                "archetype": "purchase",
                "order_id": order["order_id"],
                "user_id": order["user_id"],
                "session_start": session_start,
                "session_end": created_at,
                "device_type": random.choices(DEVICE_TYPES, weights=[45, 45, 10])[0],
                "browser": random.choice(BROWSERS),
                "traffic_source": random.choice(TRAFFIC_SOURCES),
                "has_discount": order.get("has_discount", False),
                "items": order["items"],
            }
        )

    for _ in range(config.NUMBER_OF_GENERAL_SESSIONS):
        user_id = random.choice(user_ids)
        session_start = utils.random_date(
            config.FOUNDATION_END, config.NOW - timedelta(hours=1)
        )
        archetype = random.choices(SESSION_ARCHETYPES, weights=SESSION_WEIGHTS)[0]

        if archetype == "bounce":
            duration_seconds = random.randint(2, 9)
        elif archetype == "brief":
            duration_seconds = random.randint(12, 58)
        elif archetype == "cart_abandonment":
            duration_seconds = random.randint(65, 295)
        elif archetype == "extended_research":
            duration_seconds = random.randint(310, 1200)

        raw_sessions.append(
            {
                "type": "general",
                "archetype": archetype,
                "order_id": None,
                "user_id": user_id,
                "session_start": session_start,
                "session_end": session_start + timedelta(seconds=duration_seconds),
                "device_type": random.choices(DEVICE_TYPES, weights=[40, 50, 10])[0],
                "browser": random.choice(BROWSERS),
                "traffic_source": random.choice(TRAFFIC_SOURCES),
                "has_discount": False,
                "items": [],
            }
        )

    raw_sessions.sort(key=lambda x: x["session_start"])

    orders_table, sessions_table = [], []
    clickstream_table: list[dict] = []
    session_counter = 1
    event_counter = 1

    for session in raw_sessions:
        session_id = f"SES-{str(session_counter).zfill(10)}"
        session_counter += 1

        sessions_table.append(
            {
                "session_id": session_id,
                "user_id": session["user_id"],
                "session_start": session["session_start"],
                "session_end": session["session_end"],
                "device_type": session["device_type"],
                "browser": session["browser"],
                "traffic_source": session["traffic_source"],
            }
        )

        if session["type"] == "purchase":
            orders_table.append(
                {
                    "order_id": session["order_id"],
                    "user_id": session["user_id"],
                    "session_id": session_id,
                    "created_at": session["session_end"],
                }
            )

            planned_events = [("page_view", "")]
            if random.random() < 0.6:
                planned_events.append(("search", ""))

            for item in session["items"]:
                product_id = item["product_id"]
                planned_events.append(("view_product", product_id))
                if random.random() < 0.25:
                    planned_events.append(("view_reviews", product_id))
                if random.random() < 0.20:
                    planned_events.append(("wishlist", product_id))
                for _ in range(item["quantity"]):
                    planned_events.append(("add_to_cart", product_id))

            if session["has_discount"] or random.random() < 0.2:
                planned_events.append(("apply_coupon", ""))

            planned_events.append(("checkout", ""))
            planned_events.append(("payment", ""))
            planned_events.append(("purchase", ""))

            total_span = max(
                len(planned_events),
                int(
                    (session["session_end"] - session["session_start"]).total_seconds()
                ),
            )
            step_seconds = max(1, total_span // len(planned_events))
            current_time = session["session_start"]

            for idx, (event_type, product_id) in enumerate(planned_events):
                if idx == len(planned_events) - 1:
                    event_time = session["session_end"]
                else:
                    event_time = min(
                        current_time,
                        session["session_end"]
                        - timedelta(seconds=len(planned_events) - idx),
                    )
                event_counter = append_event(
                    clickstream_table,
                    event_counter,
                    session_id,
                    session["user_id"],
                    product_id,
                    event_time,
                    event_type,
                )
                current_time = event_time + timedelta(
                    seconds=random.randint(1, max(1, step_seconds))
                )

        else:
            archetype = session["archetype"]

            if archetype == "bounce":
                event_counter = append_event(
                    clickstream_table,
                    event_counter,
                    session_id,
                    session["user_id"],
                    "",
                    session["session_start"],
                    "page_view",
                )

            elif archetype == "brief":
                product_id = random.choice(unique_product_ids)
                event_counter = append_event_sequence(
                    clickstream_table,
                    event_counter,
                    session_id,
                    session["user_id"],
                    session["session_start"],
                    session["session_end"],
                    [("page_view", ""), ("search", ""), ("view_product", product_id)],
                    min_step_seconds=4,
                    max_step_seconds=15,
                )

            elif archetype == "cart_abandonment":
                product_id = random.choice(unique_product_ids)
                event_counter = append_event_sequence(
                    clickstream_table,
                    event_counter,
                    session_id,
                    session["user_id"],
                    session["session_start"],
                    session["session_end"],
                    [
                        ("page_view", ""),
                        ("view_product", product_id),
                        ("add_to_cart", product_id),
                        (random.choice(["remove_from_cart", "wishlist"]), product_id),
                    ],
                    min_step_seconds=12,
                    max_step_seconds=45,
                )

            elif archetype == "extended_research":
                current_time = session["session_start"]
                event_counter = append_event(
                    clickstream_table,
                    event_counter,
                    session_id,
                    session["user_id"],
                    "",
                    current_time,
                    "page_view",
                )
                current_time += timedelta(seconds=random.randint(10, 30))
                for _ in range(random.randint(4, 8)):
                    if current_time >= session["session_end"]:
                        break
                    event_type = random.choices(
                        [
                            "search",
                            "view_product",
                            "view_reviews",
                            "wishlist",
                            "add_to_cart",
                            "remove_from_cart",
                        ],
                        weights=[20, 35, 15, 10, 10, 10],
                    )[0]
                    product_id = (
                        random.choice(unique_product_ids)
                        if event_type != "search"
                        else ""
                    )
                    event_counter = append_event(
                        clickstream_table,
                        event_counter,
                        session_id,
                        session["user_id"],
                        product_id,
                        current_time,
                        event_type,
                    )
                    current_time += timedelta(seconds=random.randint(25, 90))

    return orders_table, sessions_table, clickstream_table
