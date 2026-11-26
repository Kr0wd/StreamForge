"""Synthetic website-activity generator. Pure logic, no I/O; fully determined by (seed, start)."""
import json
import random
import uuid
from collections import Counter, deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone


@dataclass(frozen=True)
class Profile:
    """Funnel and traffic distribution. Each p_* is conditional on the previous step."""
    p_product: float
    p_cart: float
    p_checkout: float
    p_purchase: float
    mobile_share: float
    price_mult: float


BASE = Profile(p_product=0.60, p_cart=0.25, p_checkout=0.60, p_purchase=0.70,
               mobile_share=0.45, price_mult=1.0)
# --drift: more browsing, far fewer carts, mobile-heavy, pricier catalogue.
DRIFT = Profile(p_product=0.75, p_cart=0.12, p_checkout=0.50, p_purchase=0.50,
                mobile_share=0.80, price_mult=1.5)

COUNTRIES = ["US", "GB", "DE", "FR", "IN", "BR"]
LIST_PAGES = ["/", "/search", "/category/shoes", "/category/bags", "/category/watches"]


@dataclass(frozen=True)
class Msg:
    key: str          # session_id, so a session stays on one partition
    value: bytes
    kind: str         # "valid" | "duplicate" | "malformed"


class Generator:
    def __init__(self, seed: int, start: datetime | None = None, dup_rate: float = 0.0,
                 malformed_rate: float = 0.0, drift: bool = False, concurrency: int = 20):
        if not (0 <= dup_rate and 0 <= malformed_rate and dup_rate + malformed_rate <= 1):
            raise ValueError("dup_rate and malformed_rate must be >= 0 and sum to <= 1")
        self.rng = random.Random(seed)
        self.clock = start or datetime.now(timezone.utc)
        self.dup_rate, self.malformed_rate = dup_rate, malformed_rate
        self.profile = DRIFT if drift else BASE
        self.concurrency = concurrency
        self.sessions: list[dict] = []
        self.stats: Counter = Counter()

    def _uuid(self) -> uuid.UUID:
        return uuid.UUID(int=self.rng.getrandbits(128), version=4)

    def _plan(self) -> list[str]:
        r, p = self.rng, self.profile
        plan = ["page_view"] * (1 + int(r.expovariate(1.0)))
        if r.random() < p.p_product:
            plan += ["product_view"] * (1 + int(r.expovariate(0.7)))
            if r.random() < p.p_cart:
                plan.append("add_to_cart")
                if r.random() < p.p_checkout:
                    plan.append("checkout")
                    if r.random() < p.p_purchase:
                        plan.append("purchase")
        return plan

    def _new_session(self) -> dict:
        r, p = self.rng, self.profile
        return {
            "session_id": f"s_{r.getrandbits(48):012x}",
            "user_id": f"u{r.randrange(5000)}",
            "device": "mobile" if r.random() < p.mobile_share else r.choice(["desktop", "tablet"]),
            "country": r.choice(COUNTRIES),
            "product_id": f"p{r.randrange(200)}",
            "price": round(r.uniform(10, 200) * p.price_mult, 2),
            "plan": deque(self._plan()),
        }

    def _next_valid(self) -> dict:
        while len(self.sessions) < self.concurrency:
            self.sessions.append(self._new_session())
        s = self.rng.choice(self.sessions)
        etype = s["plan"].popleft()
        if not s["plan"]:
            self.sessions.remove(s)
        self.clock += timedelta(seconds=self.rng.expovariate(1 / 2.0))
        props = {"device": s["device"], "country": s["country"]}
        if etype == "page_view":
            page = self.rng.choice(LIST_PAGES)
        elif etype == "product_view":
            page, props = f"/product/{s['product_id']}", {**props, "product_id": s["product_id"], "price": s["price"]}
        elif etype == "add_to_cart":
            page, props = "/cart", {**props, "product_id": s["product_id"], "price": s["price"]}
        elif etype == "checkout":
            page = "/checkout"
        else:
            page, props = "/order/confirmation", {**props, "amount": s["price"]}
        return {"event_id": str(self._uuid()), "event_type": etype, "user_id": s["user_id"],
                "session_id": s["session_id"], "ts": self.clock.isoformat(), "page": page, "props": props}

    def _corrupt(self, ev: dict) -> bytes:
        """Return bytes that common.schemas.parse_event must reject."""
        k = self.rng.randrange(5)
        if k == 0:
            text = json.dumps(ev)
            return text[: len(text) // 2].encode()  # truncated JSON
        if k == 1:
            del ev[self.rng.choice(["event_id", "user_id", "session_id", "ts", "page"])]
        elif k == 2:
            ev["event_type"] = "not_a_real_event"
        elif k == 3:
            ev["ts"] = ev["ts"].replace("+00:00", "")  # naive timestamp
        else:
            ev["user_id"] = ""
        return json.dumps(ev).encode()

    def messages(self):
        """Infinite stream of Msg. stats counts exactly the messages yielded so far."""
        recent: deque[Msg] = deque(maxlen=50)
        while True:
            u = self.rng.random()
            if u < self.malformed_rate:
                ev = self._next_valid()
                msg = Msg(ev["session_id"], self._corrupt(ev), "malformed")
            elif u < self.malformed_rate + self.dup_rate and recent:
                orig = self.rng.choice(recent)
                msg = Msg(orig.key, orig.value, "duplicate")
            else:
                ev = self._next_valid()
                msg = Msg(ev["session_id"], json.dumps(ev).encode(), "valid")
                recent.append(msg)
            self.stats[msg.kind] += 1
            yield msg
