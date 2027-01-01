"""One-agent prospective paper book. No network, broker, or order submission API."""

import hmac
import json
import sqlite3
from contextlib import closing, contextmanager
from copy import deepcopy
from datetime import datetime
from decimal import ROUND_CEILING, ROUND_FLOOR, localcontext
from decimal import Decimal as D

from bt.exec.shadow import ProspectiveJournal
from bt.portfolio_engine.candidate_service import validate_portfolio_candidate_dossier

from . import arm_a_competency as competency
from . import arm_a_margin as margin, arm_a_portfolio as portfolio
from . import arm_risk as managed_risk
from .arm_a_qualification import instant, member, positive, qualified_member
from .arm_a_risk import PRODUCER, experimental_admission, mac, verify_frame
from .receipt import digest, verify_receipt

VERSION = "arm-a-005/v1"
ZERO = "0" * 64


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def candidate(terms, commit, *, latency_ms, impact_bps, protection):
    """Version the experiment independently of its eventual nomination."""
    require(
        type(latency_ms) is int and 0 < latency_ms < terms["max_quote_age_ms"],
        "latency",
    )
    require(
        type(impact_bps) is int
        and 0 <= impact_bps <= terms["paper_risk"]["slippage_bps"],
        "impact",
    )
    require(protection in ("freeze_monitor", "reduce_at_touch"), "protection")
    extra = {}
    if terms.get("experiment"):
        exp = deepcopy(terms["experiment"])
        require(
            (commit, latency_ms, impact_bps, protection)
            == tuple(
                exp[k]
                for k in ("source_commit", "latency_ms", "impact_bps", "protection")
            ),
            "simulation mismatch",
        )
        if exp.get("policy"):
            for role in ("architect", "reviewer"):
                exp["policy"].pop(role + "_signature")
        extra["experiment"] = digest(exp)
    return {
        **extra,
        "schema": VERSION,
        "model": terms["model"],
        "version": terms["model_version"],
        "prompt": "arm-a-experiment/v1" if extra else "arm-a-004/v1",
        "objective": terms["objective"],
        "source_commit": commit,
        "latency_ms": latency_ms,
        "impact_bps": impact_bps,
        "protection": protection,
        "environment": terms["paper_risk"]["environment"],
        "authority": "paper_only",
    }


@contextmanager
def transaction(path):
    with (
        closing(sqlite3.connect(path, timeout=5)) as db,
        db,
        localcontext() as precision,
    ):
        precision.prec = 60
        db.execute("BEGIN IMMEDIATE")
        yield db


def fill(state, signed, price, fee):
    held = D(state["quantity"])
    entry = D(state["entry"])
    remaining = held + signed
    if held * signed < 0:
        require(held * remaining >= 0, "position reversal")
        realized = (price - entry) * (-signed)
        entry = entry if remaining else D(0)
    else:
        realized = D(0)
        entry = (held * entry + signed * price) / remaining
    state.update(
        quantity=str(remaining),
        entry=str(entry),
        realized=str(D(state["realized"]) + realized),
        fees=str(D(state["fees"]) + fee),
    )


def check_drift(anchor, view, bps):
    for key in ("bid", "ask", "markPrice"):
        old, new = positive(anchor[key]), positive(view[key])
        require(abs(new - old) * 10000 <= old * bps, "drift")


class PaperBook:
    """Use the same private SQLite database as the ARM-A-003 reservation pool."""

    def __init__(
        self, path, contract, policy, dossier, environment, keys, admission=None
    ):
        terms = contract["terms"]
        risk = terms["paper_risk"]
        self.exp = terms.get("experiment")
        self.endowment = positive(contract["registration"]["virtual_usdt_cents"]) / 100
        if self.exp:
            require(dossier is None, "mixed admission")
            proof = experimental_admission(
                contract, admission, keys, policy["source_commit"]
            )
        else:
            require(admission is None, "mixed admission")
            validate_portfolio_candidate_dossier(dossier)
            require(
                dossier["decision"] == "candidate"
                and risk["candidate"] in dossier["candidate_digests"],
                "experimental admission",
            )
            proof = dossier["dossier_digest"]
        require(
            contract["mode"] == "paper_only"
            and terms["model"] == "codex"
            and policy
            == candidate(
                terms,
                policy["source_commit"],
                latency_ms=policy["latency_ms"],
                impact_bps=policy["impact_bps"],
                protection=policy["protection"],
            )
            and digest(policy) == risk["candidate"]
            and digest(environment) == risk["environment"],
            "experimental admission",
        )
        require(
            len(set(keys[k] for k in ("risk", "feed", "execution"))) == 3
            and all(len(keys[k]) >= 32 for k in ("risk", "feed", "execution")),
            "independent keys",
        )
        self.path = path
        self.agent = contract["agent_id"]
        self.pool = ((self.exp or {}).get("policy") or {}).get("pool")
        if self.pool:
            require(
                self.exp["cohort"] == "architect"
                and managed_risk.managed(terms)
                and self.agent in self.pool["sleeves"]
                and contract["registration"]["slot"] != 5,
                "invalid shared account",
            )
        self.mandate = digest(contract)
        self.portfolio = risk["portfolio"]
        self.listing = "bybit:linear:" + terms["bybit_linear_perpetual"][0]
        self.policy = policy
        self.terms = terms
        self.env = environment
        self.symbols = terms["bybit_linear_perpetual"]
        if len(self.symbols) > 1:
            require(
                self.exp
                and self.exp.get("timing")
                and 1 < len(self.symbols) <= 2048
                and (len(self.symbols) <= 100 or self.exp.get("positions"))
                and (len(self.symbols) <= 8 or self.exp.get("competency_revision"))
                and set(environment["members"]) == set(self.symbols),
                "unsupported basket",
            )
        else:
            require("members" not in environment, "unexpected basket")
        self.keys = keys
        self.multi = bool(self.exp and self.exp.get("positions"))
        self.one_step = bool(self.exp and self.exp["cohort"] == "hyro_one_step")
        self.end = int(datetime.fromisoformat(terms["end"]).timestamp() * 1000)
        with transaction(path) as db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS experiment(portfolio TEXT PRIMARY KEY, registration TEXT NOT NULL)"
            )
            db.execute("""CREATE TABLE IF NOT EXISTS paper_events(
              portfolio TEXT, seq INTEGER, request TEXT, source TEXT, event TEXT, payload TEXT,
              PRIMARY KEY(portfolio,seq), UNIQUE(portfolio,source), UNIQUE(event))""")
            db.execute(
                "CREATE TABLE IF NOT EXISTS paper_ack(event TEXT PRIMARY KEY, proof TEXT NOT NULL)"
            )
            db.execute(
                "CREATE TABLE IF NOT EXISTS paper_baselines(event TEXT PRIMARY KEY)"
            )
            db.execute(
                "CREATE TABLE IF NOT EXISTS isolated_control(singleton INTEGER PRIMARY KEY CHECK(singleton=1), mandate TEXT NOT NULL)"
            )
            db.execute(
                "CREATE TABLE IF NOT EXISTS pool_ack(event TEXT PRIMARY KEY, grant TEXT NOT NULL)"
            )
            db.execute(
                "CREATE TABLE IF NOT EXISTS paper_anchor(intent TEXT PRIMARY KEY, prices TEXT NOT NULL)"
            )
            db.execute(
                "CREATE TABLE IF NOT EXISTS paper_versions(mandate TEXT PRIMARY KEY, contract TEXT NOT NULL)"
            )
            db.execute("""CREATE TABLE IF NOT EXISTS paper_successions(
                id INTEGER PRIMARY KEY, portfolio TEXT, parent TEXT UNIQUE, mandate TEXT UNIQUE,
                checkpoint TEXT, registration TEXT, terms TEXT)""")
            for name in (
                "paper_successions",
                "paper_versions",
                "paper_anchor",
                "pool_ack",
                "experiment",
                "paper_events",
                "paper_ack",
                "paper_baselines",
                "isolated_control",
            ):
                for op in ("UPDATE", "DELETE"):
                    db.execute(f"""CREATE TRIGGER IF NOT EXISTS deny_{name}_{op} BEFORE {op} ON {name}
                        BEGIN SELECT RAISE(ABORT,'immutable'); END""")
            # Bind the entire database even across supervisor restarts. Existing
            # books retain their original immutable registration bytes.
            if self.exp and self.exp["cohort"] in ("self_managed", "hyro_one_step"):
                require(
                    not db.execute(
                        "SELECT 1 FROM experiment WHERE portfolio != ?",
                        (self.portfolio,),
                    ).fetchone(),
                    "isolated control requires a private book",
                )
                db.execute(
                    "INSERT OR IGNORE INTO isolated_control VALUES(1,?)",
                    (self.mandate,),
                )
            owner = db.execute("SELECT mandate FROM isolated_control").fetchone()
            lineage = db.execute(
                "SELECT mandate,registration FROM paper_successions WHERE portfolio=? ORDER BY id DESC LIMIT 1",
                (self.portfolio,),
            ).fetchone()
            link = contract.get("continuation")
            prior = db.execute(
                "SELECT registration FROM experiment WHERE portfolio=?",
                (self.portfolio,),
            ).fetchone()
            db.execute(
                "INSERT OR IGNORE INTO paper_versions VALUES(?,?)",
                (self.mandate, json.dumps(contract, sort_keys=True)),
            )
            if lineage or link:
                require(
                    link
                    and link["account"]
                    == digest([self.agent, contract["registration"], self.portfolio]),
                    "different endowment",
                )
                require(prior and self.exp and link, "missing portfolio lineage")
                current = lineage[0] if lineage else json.loads(prior[0])["mandate"]
                require(
                    not owner or owner[0] == json.loads(prior[0])["mandate"],
                    "different account",
                )
                registration = json.dumps(
                    dict(policy=policy, dossier=proof, mandate=self.mandate),
                    sort_keys=True,
                )
                if current == self.mandate:
                    require(lineage and lineage[1] == registration, "different renewal")
                else:
                    require(
                        current == contract["previous"] and current == link["parent"],
                        "superseded renewal",
                    )
                    registered = db.execute(
                        "SELECT contract FROM paper_versions WHERE mandate=?",
                        (current,),
                    ).fetchone()
                    require(
                        registered and digest(json.loads(registered[0])) == current,
                        "reopen predecessor first",
                    )
                    original = json.loads(registered[0])
                    require(
                        original["agent_id"] == self.agent
                        and original["registration"] == contract["registration"]
                        and original["terms"]["experiment"]["cohort"]
                        == self.exp["cohort"]
                        and datetime.fromisoformat(original["terms"]["end"])
                        <= datetime.fromisoformat(terms["start"]),
                        "invalid renewal",
                    )
                    row = db.execute(
                        "SELECT payload FROM paper_events WHERE portfolio=? ORDER BY seq DESC LIMIT 1",
                        (self.portfolio,),
                    ).fetchone()
                    state = json.loads(row[0]) if row else {}
                    require(
                        link["event"] == state.get("event_id", ZERO)
                        and link["sequence"] == state.get("sequence", 0),
                        "different checkpoint",
                    )
                    if state:
                        require(
                            state["agent_id"] == self.agent
                            and state["event_id"]
                            == digest(
                                {k: v for k, v in state.items() if k != "event_id"}
                            )
                            and not (
                                state["halt"]
                                or D(state["remaining"])
                                or D(state["quantity"])
                                or portfolio.legs(state)
                            ),
                            "unsettled account",
                        )
                        require(
                            db.execute(
                                "SELECT 1 FROM paper_ack JOIN paper_baselines USING(event) WHERE event=? AND proof=?",
                                (
                                    link["event"],
                                    mac(self.keys["execution"], "vm2:" + link["event"]),
                                ),
                            ).fetchone(),
                            "unconfirmed renewal",
                        )
                    if db.execute(
                        "SELECT 1 FROM sqlite_master WHERE name='paper_risk'"
                    ).fetchone():
                        require(
                            not db.execute(
                                "SELECT 1 FROM paper_risk r WHERE r.portfolio=? AND NOT EXISTS (SELECT 1 FROM paper_events e WHERE e.portfolio=r.portfolio AND e.source=r.intent)",
                                (self.portfolio,),
                            ).fetchone(),
                            "unsettled risk",
                        )
                    db.execute(
                        "INSERT INTO paper_successions(portfolio,parent,mandate,checkpoint,registration,terms) VALUES(?,?,?,?,?,?)",
                        (
                            self.portfolio,
                            current,
                            self.mandate,
                            link["event"],
                            registration,
                            json.dumps(terms, sort_keys=True),
                        ),
                    )
                return
            require(
                not owner or owner[0] == self.mandate,
                "isolated control requires a private book",
            )
            registration = json.dumps(
                {
                    "policy": policy,
                    "dossier": proof,
                    "mandate": self.mandate,
                },
                sort_keys=True,
            )
            db.execute(
                "INSERT OR IGNORE INTO experiment VALUES(?,?)",
                (self.portfolio, registration),
            )
            require(
                db.execute(
                    "SELECT registration FROM experiment WHERE portfolio=?",
                    (self.portfolio,),
                ).fetchone()[0]
                == registration,
                "portfolio already bound",
            )

    def _head(self, db):
        active = db.execute(
            "SELECT mandate FROM paper_successions WHERE portfolio=? ORDER BY id DESC LIMIT 1",
            (self.portfolio,),
        ).fetchone()
        require(not active or active[0] == self.mandate, "superseded mandate")
        row = db.execute(
            "SELECT payload FROM paper_events WHERE portfolio=? ORDER BY seq DESC LIMIT 1",
            (self.portfolio,),
        ).fetchone()
        if row:
            return json.loads(row[0])
        return {
            "sequence": 0,
            "event_id": ZERO,
            "observed_ms": 0,
            "quantity": "0",
            "entry": "0",
            "fees": "0",
            "funding": "0",
            "realized": "0",
            "net": "0",
            "remaining": "0",
            "opened_ms": 0,
            "last_quote_ms": 0,
            "halt": None,
            "peak": "0",
            "protecting": False,
        }

    def _confirmed(self, db, event):
        return not event["sequence"] or bool(
            db.execute(
                "SELECT 1 FROM paper_ack WHERE event=?", (event["event_id"],)
            ).fetchone()
        )

    def _duplicate(self, db, source, request):
        row = db.execute(
            "SELECT request,payload FROM paper_events WHERE portfolio=? AND source=?",
            (self.portfolio, source),
        ).fetchone()
        if row:
            require(row[0] == request, "conflicting replay")
            return json.loads(row[1])

    def _append(
        self,
        db,
        event,
        source,
        request,
        now,
        kind,
        frame=None,
        qty="0",
        price="0",
        fee="0",
    ):
        instant(now)
        require(now >= event["observed_ms"], "clock regression")
        if kind != "veto":
            event.pop("gate", None)
        event.update(
            schema=VERSION,
            agent_id=self.agent,
            mandate=self.mandate,
            portfolio=self.portfolio,
            candidate=digest(self.policy),
            source_commit=self.policy["source_commit"],
            listing=event.get("listing", self.listing),
            sequence=event["sequence"] + 1,
            previous=event.pop("event_id"),
            observed_ms=now,
            kind=kind,
            frame=frame,
            fill_quantity=qty,
            fill_price=price,
            fee=fee,
            order_rights=False,
            mode="paper",
            net=str(D(event["realized"]) - D(event["fees"]) - D(event["funding"])),
        )
        if frame is None:
            event.pop("valuation", None)
        if self.multi:
            previous = self._head(db)
            marks = event.pop("_marks", previous.get("book", {}).get("marks", {}))
            book = portfolio.transition(
                self.terms, self.endowment, previous, event, marks
            )
            event.update(
                book=book,
                funding=book["funding"],
                net=str(D(event["realized"]) - D(event["fees"]) - D(book["funding"])),
                peak=str(max(D(event["peak"]), D(book["equity"]) - self.endowment)),
            )
            if self.one_step:
                event["one_step"] = portfolio.evaluation(
                    self.terms, self.endowment, previous, event
                )
        elif self.one_step:
            from .arm_a_onestep import advance

            event["one_step"] = advance(self.terms, self._head(db), event)
        event["event_id"] = digest(event)
        db.execute(
            "INSERT INTO paper_events VALUES(?,?,?,?,?,?)",
            (
                self.portfolio,
                event["sequence"],
                request,
                source,
                event["event_id"],
                json.dumps(event),
            ),
        )
        return event

    def submit(self, intent, envelope, now, *, observation=None):
        """Persist the proposal even for vetoes. No fills before VM2 acknowledgement."""
        doc = envelope["receipt"]
        risk = doc["result"]
        require(
            verify_receipt(doc)
            and doc["producer"] == PRODUCER
            and doc["milestone"] == "ARM-A-003"
            and doc["source_commit"] == self.policy["source_commit"]
            and hmac.compare_digest(
                envelope["signature"], mac(self.keys["risk"], doc["receipt_digest"])
            ),
            "untrusted risk",
        )
        require(
            risk["agent_id"] == self.agent
            and risk.get("experiment") == (self.mandate if self.exp else None)
            and risk["mandate"] == self.mandate
            and risk["portfolio"] == self.portfolio
            and risk["intent_id"] == intent.intent_id
            and risk["order_digest"] == digest(vars(intent))
            and risk["listing_id"] in self.terms_listings
            and risk["order_rights"] is False
            and risk["observed_ms"] <= now,
            "wrong risk binding",
        )
        with transaction(self.path) as db:
            receipt = doc["receipt_digest"]
            old = self._duplicate(db, intent.intent_id, receipt)
            if old:
                return old
            stored = db.execute(
                "SELECT envelope FROM paper_risk WHERE intent=?", (intent.intent_id,)
            ).fetchone()
            require(stored and json.loads(stored[0]) == envelope, "missing reservation")
            s = self._head(db)
            require(
                not s["halt"] and not D(s["remaining"]) and self._confirmed(db, s),
                "reconciliation required",
            )
            if self.multi:
                s = portfolio.select_leg(s, risk["listing_id"], risk["side"])
            elif D(s["quantity"]):
                require(
                    s["episode"] == risk["episode"]
                    and s["listing"] == risk["listing_id"],
                    "open episode",
                )
            accepted = risk["status"] == "reserved"
            timing = self.exp and self.exp.get("timing")
            s.pop("gate", None)
            if (
                accepted
                and not intent.reduce_only
                and timing
                and "max_drift_bps" in timing
            ):
                require(observation is not None, "missing observation")
                data = verify_frame(
                    observation, self.keys["feed"], self.policy["source_commit"]
                )
                _, view = self._validated_quote(data, data["as_of"], risk["listing_id"])
                anchor = {k: view[k] for k in ("bid", "ask", "markPrice")}
                db.execute(
                    "INSERT INTO paper_anchor VALUES(?,?)",
                    (intent.intent_id, json.dumps(anchor)),
                )
            signed = (
                positive(intent.quantity) * (1 if intent.side == "buy" else -1)
                if accepted
                else D(0)
            )
            if accepted:
                require(
                    intent.side in ("buy", "sell")
                    and (signed * D(s["quantity"]) < 0) == intent.reduce_only
                    and (
                        not intent.reduce_only or abs(signed) <= abs(D(s["quantity"]))
                    ),
                    "invalid direction",
                )
            s.update(
                listing=risk["listing_id"],
                episode=risk["episode"],
                decision_id=risk["parent"],
                intent_id=intent.intent_id,
                risk=receipt,
                order_digest=risk["order_digest"],
                limit=intent.price,
                remaining=str(signed) if accepted else "0",
                eligible_ms=now + self.policy["latency_ms"],
                expires_ms=risk["expires_ms"],
                protecting=False,
            )
            if accepted and s["eligible_ms"] >= s["expires_ms"]:
                s["remaining"] = "0"
                kind = "expired"
            else:
                kind = "working" if accepted else "veto"
            return self._append(db, s, intent.intent_id, receipt, now, kind)

    @property
    def terms_listings(self):
        return tuple("bybit:linear:" + s for s in self.symbols)

    def _quote(self, frame, now, listing=None):
        listing = listing or self.listing
        data = verify_frame(frame, self.keys["feed"], self.policy["source_commit"])
        return self._validated_quote(data, now, listing)

    def _validated_quote(self, data, now, listing):
        require(listing in self.terms_listings, "unapproved listing")
        env = member(self.env, listing.split(":")[-1])
        rows = [r for r in data["rows"] if r["listing_id"] == listing]
        require(
            len(rows) == 1
            and rows[0]["state"] == "fresh"
            and rows[0]["revision"] == digest(env["listing"])
            and rows[0]["status"] == "Trading"
            and rows[0]["stream"] == "subscribed"
            and set(data["inventory"].values()) == {"ok"},
            "stale",
        )
        q = rows[0]["quote"]
        stamp = q["exchange_time"]
        require(
            stamp <= q["receive_time"] <= data["as_of"] <= now
            and now - stamp <= min(15000, self.terms["max_quote_age_ms"]),
            "stale",
        )
        view = q["view"]
        if self.exp:
            positive(view["markPrice"])
            positive(view["indexPrice"])
            positive(view["lastPrice"])
        bid, ask = positive(view["bid"]), positive(view["ask"])
        require(
            bid < ask and positive(view["bid_size"]) and positive(view["ask_size"]),
            "invalid depth",
        )
        return stamp, view

    def validation_expiry(self, exam, now):
        return competency.verify(
            self.terms, self.agent, self.mandate, self.env, exam, self.keys, now
        )

    def preflight(self, frame, exam, now):
        """Produce VM1 evidence before any experimental decision call."""
        require(
            self.exp
            and datetime.fromisoformat(self.terms["start"])
            <= instant(now)
            < datetime.fromisoformat(self.terms["end"]),
            "outside experiment",
        )
        data = verify_frame(frame, self.keys["feed"], self.policy["source_commit"])
        risk = self.terms["paper_risk"] | {"agent_id": self.agent}

        def exact(value, scale):
            units = positive(value) * scale
            require(units == int(units), "unsupported precision")
            return int(units)

        rules, views = {}, {}
        continuous = self.exp.get("competency_revision")
        expiry = self.validation_expiry(exam, now) if continuous else self.end
        stamp = self.end
        expanded = bool(continuous and len(self.symbols) > 8)
        index = {}
        for row in data["rows"]:
            index.setdefault(row["listing_id"], []).append(row)
        for key in self.terms_listings:
            symbol = key.split(":")[-1]
            if expanded:
                env = member(self.env, symbol) | {"expires_ms": expiry}
                try:
                    (row,) = index[key]
                    require(
                        symbol in exam["validation"]["body"]["evidence"]
                        and row["symbol"] == symbol,
                        "unqualified_symbol",
                    )
                    competency.active_spec(self.env, risk, row, expiry)
                    observed, view = self._validated_quote(data, now, key)
                    competency.market_check(view, env, risk["divergence_bps"])
                    views[key] = view
                except (
                    ValueError,
                    KeyError,
                    TypeError,
                    ArithmeticError,
                    AttributeError,
                ):
                    pass  # A missing instrument cannot be selected for a new decision.
            else:
                (row,) = index[key]
                observed, views[key] = self._validated_quote(data, now, key)
                stamp = min(stamp, observed)
                env = (
                    competency.active_spec(self.env, risk, row, expiry)
                    if continuous
                    else qualified_member(self.env, exam, risk, row, now)
                )
            expiry = min(expiry, env["expires_ms"])
            listing = env["listing"]
            lot = listing["lotSizeFilter"]
            rules[key] = {
                "tick_nanos": exact(listing["priceFilter"]["tickSize"], 10**9),
                "lot_nanos": exact(lot["qtyStep"], 10**9),
                "minimum_cents": exact(lot["minNotionalValue"], 100),
                "taker_fee_ppm": exact(env["fee_rate"], 10**6),
                "maintenance_ppm": exact(
                    max(positive(t["maintenance_margin_rate"]) for t in env["tiers"]),
                    10**6,
                ),
                "funding_cap_ppm": exact(env["funding_cap"], 10**6),
                "funding_period_ms": exact(env["funding_interval_hours"], 3600000),
            }
        with transaction(self.path) as db:
            state = self._head(db)
            require(
                not state["halt"]
                and not D(state["remaining"])
                and (self.multi or stamp >= state["last_quote_ms"])
                and (
                    not state["sequence"]
                    or db.execute(
                        "SELECT 1 FROM paper_baselines WHERE event=?",
                        (state["event_id"],),
                    ).fetchone()
                ),
                "unreconciled book",
            )
            if db.execute(
                "SELECT 1 FROM sqlite_master WHERE name='paper_risk'"
            ).fetchone():
                require(
                    not db.execute(
                        "SELECT 1 FROM paper_risk WHERE portfolio=? AND reservation IS NOT NULL AND intent NOT IN (SELECT intent FROM paper_reconciled)",
                        (self.portfolio,),
                    ).fetchone(),
                    "pending risk",
                )
            qty = D(state["quantity"])
            active = state["listing"] if qty else self.listing
            if expanded:
                # Only the selected decision rows bind quote age at VM2 reserve.
                # Never let a stale unrelated row shorten this account attestation.
                stamp = now
                if qty:
                    require(
                        active.split(":")[-1] in exam["validation"]["body"]["evidence"],
                        "unqualified_position",
                    )
                    stamp, views[active] = self._validated_quote(data, now, active)
                    require(stamp >= state["last_quote_ms"], "stale_position")
            require(
                active in views if qty else len(views) >= min(10, len(self.symbols)),
                "insufficient fresh coverage",
            )
            mark = positive(views[active]["markPrice"]) if qty else D(0)
            equity = self.endowment + D(state["net"]) + qty * (mark - D(state["entry"]))
            require(self.multi or equity > 0, "insolvent")
            position = int(qty * mark * 100)
            require(not qty or position, "unrepresentable position")
            account = {
                "rules": rules,
                "as_of_ms": now,
                "equity_cents": int(equity * 100),
                "positions": {active: position} if qty else {},
                "orders": [],
                "qualified_until": min(
                    self.end,
                    expiry,
                    stamp + self.terms["max_quote_age_ms"] + 1,
                ),
            }
            if self.multi:
                names = [v["listing"] for v in portfolio.legs(state).values()]
                require(
                    all(
                        n in views
                        and n.split(":")[-1] in exam["validation"]["body"]["evidence"]
                        for n in names
                    ),
                    "unqualified_position",
                )
                marks = margin.prices(self.terms, self.env, state, data, now)
                snap = margin.simulate(
                    self.terms, self.endowment, state, marks, self.listing, "long", now
                )
                require(
                    D(snap["equity"]) > D(snap["maintenance"])
                    and not snap["uncertain"],
                    "margin",
                )
                positions = {}
                details = {}
                for k, v in snap["legs"].items():
                    n = v["listing"]
                    amount = int(D(v["quantity"]) * D(marks[n]["mark"]) * 100)
                    require(amount, "unrepresentable position")
                    positions[n] = positions.get(n, 0) + amount
                    details[k] = dict(
                        signed_cents=amount,
                        entry=v["entry"],
                        quantity=v["quantity"],
                        opened_ms=v["opened_ms"],
                    )
                    account["qualified_until"] = min(
                        account["qualified_until"],
                        marks[n]["stamp"] + self.terms["max_quote_age_ms"] + 1,
                    )
                account.update(
                    positions=positions,
                    equity_cents=int(D(snap["equity"]) * 100),
                    margin_book={
                        k: snap[k]
                        for k in (
                            "leverage",
                            "anchor",
                            "initial",
                            "maintenance",
                            "available",
                            "gross",
                            "floating",
                            "net_exposure",
                            "funding",
                        )
                    }
                    | {"legs": details},
                )
            if expanded:
                account["eligible_listings"] = sorted(views)
            if continuous:
                account["spec_validation"] = digest(exam["validation"])
            scope = digest([self.mandate, frame["receipt"]["receipt_digest"], account])
            return account | {
                "qualification": mac(self.keys["risk"], "paper-exam/v1:" + scope)
            }

    def tick(
        self,
        now,
        frame=None,
        *,
        connected,
        quota_ok,
        journal_ok,
        manual_stop=False,
        pool_factor=None,
        qualification=None,
    ):
        """Independent watchdog. Invoke on a timer even with no model or quotes."""
        with transaction(self.path) as db:
            s = self._head(db)
            if not s["sequence"]:
                return None
            switching = False
            if self.multi and portfolio.legs(s):
                idle = not D(s["quantity"]) and not D(s["remaining"])
                draining = s["halt"] and s["protecting"] and frame
                candidates = list(portfolio.legs(s).values())
                chosen = candidates[0] if idle else None
                if draining:
                    candidates.sort(key=lambda v: v["listing"] != s["listing"])
                    for candidate in candidates:
                        name = candidate["listing"]
                        try:
                            stamp, _ = self._quote(frame, now, name)
                        except (
                            KeyError,
                            ValueError,
                            ArithmeticError,
                            TypeError,
                            AttributeError,
                        ):
                            continue
                        last = portfolio.select_leg(s, name, candidate["side"])[
                            "last_quote_ms"
                        ]
                        if stamp <= last:
                            continue
                        if idle or name != s["listing"]:
                            chosen = candidate
                        break
                if chosen:
                    s = portfolio.select_leg(s, chosen["listing"], chosen["side"])
                    s.update(chosen["binding"])
                    switching = True
            listing = s["listing"]
            env = member(self.env, listing.split(":")[-1])
            rules_expired = now >= env["expires_ms"]
            if self.exp and self.exp.get("competency_revision"):
                try:
                    self.validation_expiry(qualification, now)
                    rules_expired = (
                        listing.split(":")[-1]
                        not in qualification["validation"]["body"]["evidence"]
                    )
                except (
                    KeyError,
                    ValueError,
                    TypeError,
                    ArithmeticError,
                    AttributeError,
                    OverflowError,
                    OSError,
                ):
                    rules_expired = True
            inputs = [now, frame, connected, quota_ok, journal_ok, manual_stop]
            if self.exp and self.exp.get("competency_revision"):
                inputs.append(rules_expired)
            if self.pool:
                inputs.append(pool_factor)
            request = digest(inputs)
            old = self._duplicate(db, request, request)
            if old:
                return old
            require(now >= s["observed_ms"], "clock regression")
            stamp, view, ref = 0, None, None
            if frame:
                try:
                    stamp, view = self._quote(frame, now, listing)
                    ref = frame["receipt"]["receipt_digest"]
                except (
                    ValueError,
                    ArithmeticError,
                    KeyError,
                    TypeError,
                    AttributeError,
                ):
                    pass
            reason = next(
                (
                    name
                    for name, failed in (
                        ("manual_stop", manual_stop is not False),
                        ("expiry", now >= self.end),
                        (
                            "holding_limit",
                            s["opened_ms"]
                            and now
                            >= s["opened_ms"] + self.terms["max_hold_seconds"] * 1000,
                        ),
                        ("disconnect", connected is not True),
                        ("quota", quota_ok is not True),
                        ("journal", journal_ok is not True),
                        ("stale", not view),
                        ("rules_expired", rules_expired),
                    )
                    if failed
                ),
                None,
            )
            held = D(s["quantity"])
            if self.pool:
                if (
                    type(pool_factor) is not int
                    or pool_factor not in (10000, self.pool["tightened_bps"])
                    or not pool_factor
                ):
                    reason = reason or "margin"
                    pool_factor = 0
                confirmed = self._confirmed(db, s)
                if confirmed:
                    row = db.execute(
                        "SELECT grant FROM pool_ack WHERE event=?", (s["event_id"],)
                    ).fetchone()
                    require(row, "missing shared acknowledgement")
                    grant = self._verify_pool(s["event_id"], json.loads(row[0]))
                    if (
                        grant["pool_denied"]
                        and D(s["remaining"])
                        and not s["protecting"]
                        and not reason
                    ):
                        s["remaining"] = "0"
                        return self._append(db, s, request, request, now, "veto")
                    pool_factor = min(pool_factor, grant["pool_factor"])
                if (
                    not confirmed
                    and not reason
                    and not held
                    and D(s["remaining"])
                    and now < s["expires_ms"]
                ):
                    return None
            if stamp and stamp < s["last_quote_ms"]:
                reason = "stale"
                view = None
                ref = None
            fresh = view is not None and stamp > s["last_quote_ms"]
            if fresh:
                s["last_quote_ms"] = stamp
            if self.exp and view and ref:
                s["valuation"] = {
                    "mark": view["markPrice"],
                    "maintenance_rate": str(
                        max(
                            positive(t["maintenance_margin_rate"]) for t in env["tiers"]
                        )
                    ),
                }
            periods = 0
            if self.multi:
                if switching and s["halt"]:
                    s.update(
                        protecting=True,
                        remaining=str(-held),
                        eligible_ms=now + self.policy["latency_ms"],
                    )
                    return self._append(db, s, request, request, now, "halt")
                if view:
                    try:
                        data = verify_frame(
                            frame, self.keys["feed"], self.policy["source_commit"]
                        )
                        marks = margin.prices(
                            self.terms, self.env, s, data, now, [listing]
                        )
                        s["_marks"] = marks
                        if not rules_expired and any(
                            n.split(":")[-1]
                            not in qualification["validation"]["body"]["evidence"]
                            for n in marks
                        ):
                            reason = reason or "rules_expired"
                        snap = margin.simulate(
                            self.terms,
                            self.endowment,
                            s,
                            marks,
                            listing,
                            s["side"],
                            now,
                        )
                        violation = portfolio.gate(
                            self.terms, self.endowment, snap, s, now, increase=False
                        )
                        if margin.policy_breach(
                            self.terms,
                            self.env,
                            snap,
                            s,
                            self.endowment,
                            self.agent,
                            pool_factor,
                        ):
                            reason = reason or "margin"
                        if violation:
                            reason = reason or (
                                violation
                                if violation in ("liquidation", "loss")
                                else "one_step"
                                if violation.startswith("one_step")
                                else "margin"
                            )
                        if any(
                            now
                            >= v["opened_ms"] + self.terms["max_hold_seconds"] * 1000
                            for v in snap["legs"].values()
                        ):
                            reason = reason or "holding_limit"
                    except (ValueError, KeyError, ArithmeticError, TypeError):
                        reason = reason or "stale"
                        # Permit independent reductions on a fresh executable leg.
                        if s["protecting"]:
                            marks = dict(s["book"]["marks"])
                            try:
                                marks.update(
                                    margin.prices(
                                        self.terms, self.env, None, data, now, [listing]
                                    )
                                )
                            except (ValueError, KeyError, ArithmeticError, TypeError):
                                return None
                            s["_marks"] = marks
                if switching and not reason and fresh:
                    return self._append(db, s, request, request, now, "mark", ref)
            elif held:
                # Conservative reserve at every UTC funding boundary. Never credit predicted funding.
                period = int(positive(env["funding_interval_hours"]) * 3600000)
                periods = now // period - s["observed_ms"] // period
                touch = (
                    positive(view["bid" if held > 0 else "ask"])
                    if view
                    else D(s["entry"])
                )
                s["funding"] = str(
                    D(s["funding"])
                    + periods
                    * abs(held)
                    * max(touch, D(s["entry"]))
                    * positive(env["funding_cap"])
                )
                pnl = (
                    D(s["realized"])
                    - D(s["fees"])
                    - D(s["funding"])
                    + held * (touch - D(s["entry"]))
                )
                s["peak"] = str(max(D(s["peak"]), pnl))
                autonomous = self.exp and self.exp["cohort"] in (
                    "self_managed",
                    "hyro_one_step",
                )
                if self.one_step and view:
                    from .arm_a_onestep import advance

                    progress = advance(
                        self.terms,
                        self._head(db),
                        dict(
                            s,
                            observed_ms=now,
                            net=str(D(s["realized"]) - D(s["fees"]) - D(s["funding"])),
                            fill_quantity="0",
                        ),
                    )
                    if (
                        progress["breaches"]
                        or progress.get("missing_midnight")
                        or progress.get("classification_review")
                    ):
                        reason = reason or "one_step"
                if self.exp and view:
                    mark = positive(view["markPrice"])
                    equity = self.endowment + pnl + held * (mark - touch)
                    notional = abs(held) * mark
                    maintenance = notional * max(
                        positive(t["maintenance_margin_rate"]) for t in env["tiers"]
                    )
                    if managed_risk.managed(self.terms) and managed_risk.breached(
                        self.terms,
                        env,
                        equity,
                        max(D(0), D(s["peak"]) - pnl),
                        notional,
                        self.agent,
                        pool_factor,
                    ):
                        reason = reason or "margin"
                    if equity <= maintenance:
                        reason = "liquidation"
                    elif (
                        not autonomous
                        and equity - maintenance
                        <= positive(self.terms["paper_risk"]["buffer_cents"]) / 100
                    ):
                        reason = reason or "margin"
                if not autonomous and (D(s["peak"]) - pnl) * 100 >= min(
                    self.terms["daily_drawdown_usdt_cents"],
                    self.terms["total_drawdown_usdt_cents"],
                ):
                    reason = reason or "loss"
            if (
                not self.multi
                and self.exp
                and view
                and not s["halt"]
                and D(s["remaining"])
            ):
                # Re-price pending increases before each partial fill. Never
                # enlarge a reservation or veto an emergency reduction here.
                remaining = D(s["remaining"])
                if remaining * held >= 0:
                    mark = positive(view["markPrice"])
                    risk = self.terms["paper_risk"]
                    equity = (
                        self.endowment
                        + D(s["realized"])
                        - D(s["fees"])
                        - D(s["funding"])
                        + held * (mark - D(s["entry"]))
                    )
                    gross = abs(held) * mark + abs(remaining) * max(
                        mark, D(s["limit"]), positive(view["ask"])
                    )
                    cap = (
                        min(
                            positive(risk[k])
                            for k in ("gross_cents", "net_cents", "cluster_cents")
                        )
                        / 100
                    )
                    if self.one_step and not reason and ref:
                        from .arm_a_onestep import block

                        gate = block(
                            self.terms, s, now, gross, equity, listing.split(":")[-1]
                        )
                        if gate:
                            s.update(remaining="0", gate=gate)
                            return self._append(
                                db, s, request, request, now, "veto", ref
                            )
                    if self.exp.get("policy"):
                        cap = min(
                            cap,
                            equity
                            * positive(self.exp["policy"]["allocation_bps"])
                            / 10000,
                        )
                    if managed_risk.managed(self.terms) and managed_risk.breached(
                        self.terms,
                        env,
                        equity,
                        max(D(0), D(s["peak"]) + self.endowment - equity),
                        gross,
                        self.agent,
                        pool_factor,
                    ):
                        reason = reason or "margin"
                    deviation = max(
                        abs(mark - positive(view[k]))
                        for k in ("indexPrice", "lastPrice", "ask", "bid")
                    )
                    if (
                        gross > cap
                        or gross
                        * (
                            1
                            + 2 * positive(env["fee_rate"])
                            + positive(env["funding_cap"])
                        )
                        > equity
                        or deviation * 10000 > mark * positive(risk["divergence_bps"])
                        or gross >= positive(env["tiers"][-1]["notional_cap"])
                    ):
                        reason = reason or "margin"
            if self.exp and len(self.symbols) > 8:
                if (
                    not held
                    and not D(s["remaining"])
                    and reason in ("stale", "rules_expired")
                ):
                    # A flat book has no exposure to the previously traded contract.
                    # The next entry always needs a fresh, verified lease.
                    return None
            if (
                self.exp
                and not reason
                and view
                and D(s["remaining"])
                and not s["protecting"]
                and held * D(s["remaining"]) >= 0
            ):
                timing = self.exp.get("timing") or {}
                try:
                    if "max_drift_bps" in timing:
                        anchor = db.execute(
                            "SELECT prices FROM paper_anchor WHERE intent=?",
                            (s["intent_id"],),
                        ).fetchone()
                        require(anchor, "missing_anchor")
                        check_drift(
                            json.loads(anchor[0]), view, timing["max_drift_bps"]
                        )
                    if len(self.symbols) > 8 or "max_drift_bps" in timing:
                        competency.market_check(
                            view, env, self.terms["paper_risk"]["divergence_bps"]
                        )
                except (ValueError, KeyError, ArithmeticError, TypeError) as exc:
                    s["remaining"] = "0"
                    s["gate"] = (
                        str(exc)
                        if str(exc)
                        in {
                            "missing_anchor",
                            "drift",
                            "invalid_tick",
                            "thin_depth",
                            "dislocated_market",
                            "invalid_depth",
                        }
                        else "invalid_depth"
                    )
                    return self._append(db, s, request, request, now, "veto", ref)
            if reason and not s["halt"]:
                s["halt"] = reason
                s["remaining"] = "0"
                if held and self.policy["protection"] == "reduce_at_touch":
                    s.update(
                        protecting=True,
                        remaining=str(-held),
                        eligible_ms=now + self.policy["latency_ms"],
                    )
                return self._append(db, s, request, request, now, "halt", ref)
            remaining = D(s["remaining"])
            if not remaining or (s["halt"] and not s["protecting"]):
                if held and (fresh or periods):
                    return self._append(db, s, request, request, now, "mark", ref)
                return None
            if not s["protecting"] and now >= s["expires_ms"]:
                s["remaining"] = "0"
                return self._append(db, s, request, request, now, "expired", ref)
            if not (
                fresh
                and connected is True
                and stamp >= s["eligible_ms"]
                and (s["protecting"] or self._confirmed(db, s))
            ):
                if (fresh and (held or stamp >= s["eligible_ms"])) or (
                    held and periods
                ):
                    return self._append(db, s, request, request, now, "mark", ref)
                return None
            buy = remaining > 0
            side = "ask" if buy else "bid"
            tick = positive(env["listing"]["priceFilter"]["tickSize"])
            step = positive(env["listing"]["lotSizeFilter"]["qtyStep"])
            touch = positive(view[side])
            raw = touch * (
                1 + D(self.policy["impact_bps"]) * (1 if buy else -1) / 10000
            )
            price = (raw / tick).to_integral_value(
                rounding=ROUND_CEILING if buy else ROUND_FLOOR
            ) * tick
            available = positive(view[side + "_size"]) // step * step
            if (
                managed_risk.managed(self.terms)
                and self.terms["experiment"]["policy"].get("tail_floor")
                and not s["protecting"]
                and held * remaining >= 0
            ):
                exit_size = positive(view["bid_size" if buy else "ask_size"])
                exit_room = max(D(0), exit_size - abs(held)) // step * step
                available = min(available, exit_room)
            if (
                price <= 0
                or not available
                or (
                    not s["protecting"]
                    and (price > D(s["limit"]) if buy else price < D(s["limit"]))
                )
            ):
                return self._append(db, s, request, request, now, "no_fill", ref)
            signed = min(abs(remaining), available) * (1 if buy else -1)
            fee = abs(signed) * price * positive(env["fee_rate"])
            if self.multi and held * signed >= 0:
                gate, projected = margin.assess(
                    self.terms,
                    self.endowment,
                    s,
                    s["_marks"],
                    listing,
                    s["side"],
                    now,
                    signed,
                    price,
                )
                if margin.policy_breach(
                    self.terms,
                    self.env,
                    projected,
                    s,
                    self.endowment,
                    self.agent,
                    pool_factor,
                ):
                    gate = gate or "loss_budget"
                if gate:
                    s.update(remaining="0", gate=gate)
                    return self._append(db, s, request, request, now, "veto", ref)
            elif self.one_step and held * signed >= 0:
                from .arm_a_onestep import block

                after = equity + signed * (mark - price) - fee
                gate = block(
                    self.terms,
                    s,
                    now,
                    max(gross, abs(held + signed) * price),
                    after,
                    listing.split(":")[-1],
                )
                if gate:
                    s.update(remaining="0", gate=gate)
                    return self._append(db, s, request, request, now, "veto", ref)
            fill(s, signed, price, fee)
            s["remaining"] = str(remaining - signed)
            if not held:
                s["opened_ms"] = now
            if not D(s["quantity"]):
                s.update(opened_ms=0, protecting=False)
            kind = (
                "partial"
                if D(s["remaining"])
                else "filled"
                if D(s["quantity"])
                else "closed"
            )
            return self._append(
                db,
                s,
                request,
                request,
                now,
                kind,
                ref,
                str(signed),
                str(price),
                str(fee),
            )

    def pending(self):
        with transaction(self.path) as db:
            rows = db.execute(
                "SELECT payload FROM paper_events WHERE portfolio=? AND event NOT IN (SELECT event FROM paper_ack) ORDER BY seq LIMIT 100",
                (self.portfolio,),
            ).fetchall()
        for (payload,) in rows:
            event = json.loads(payload)
            yield {
                "event": event,
                "signature": mac(self.keys["execution"], "vm1:" + event["event_id"]),
            }

    def _verify_pool(self, event_id, ack):
        require(isinstance(ack, dict), "missing portfolio proof")
        grant = {k: v for k, v in ack.items() if k != "signature"}
        require(
            set(grant) == {"portfolio_receipt", "pool_denied", "pool_factor"}
            and type(grant["pool_denied"]) is bool
            and type(grant["pool_factor"]) is int
            and grant["pool_factor"] in (0, 10000, self.pool["tightened_bps"])
            and hmac.compare_digest(
                ack.get("signature", ""),
                mac(self.keys["execution"], "pool:" + digest([event_id, grant])),
            ),
            "invalid portfolio proof",
        )
        return grant

    def acknowledge(self, event_id, proof, *, pool_ack=None):
        require(
            hmac.compare_digest(proof, mac(self.keys["execution"], "vm2:" + event_id)),
            "invalid acknowledgement",
        )
        with transaction(self.path) as db:
            row = db.execute(
                "SELECT payload FROM paper_events WHERE portfolio=? AND event=?",
                (self.portfolio, event_id),
            ).fetchone()
            require(row, "unknown event")
            s = json.loads(row[0])
            if s["sequence"] > 1:
                require(
                    db.execute(
                        "SELECT 1 FROM paper_ack WHERE event=?", (s["previous"],)
                    ).fetchone(),
                    "acknowledgement gap",
                )
            if self.pool:
                self._verify_pool(event_id, pool_ack)
                db.execute(
                    "INSERT OR IGNORE INTO pool_ack VALUES(?,?)",
                    (event_id, json.dumps(pool_ack)),
                )
                require(
                    json.loads(
                        db.execute(
                            "SELECT grant FROM pool_ack WHERE event=?", (event_id,)
                        ).fetchone()[0]
                    )
                    == pool_ack,
                    "conflicting pool proof",
                )
            db.execute("INSERT OR IGNORE INTO paper_ack VALUES(?,?)", (event_id, proof))

    def reconcile(self, *, shutdown=False):
        with transaction(self.path) as db:
            s = self._head(db)
            require(self._confirmed(db, s), "unconfirmed journal")
            totals = {"quantity": "0", "entry": "0", "realized": "0", "fees": "0"}
            previous = ZERO
            prior = {}
            versions = {}
            for ref, raw in db.execute("SELECT mandate,contract FROM paper_versions"):
                historic = json.loads(raw)
                require(digest(historic) == ref, "invalid contract archive")
                versions[ref] = historic["terms"]

            for payload, proof in db.execute(
                "SELECT payload,proof FROM paper_events LEFT JOIN paper_ack USING(event) WHERE portfolio=? ORDER BY seq",
                (self.portfolio,),
            ):
                e = json.loads(payload)
                event_id = e.pop("event_id")
                require(
                    previous == e["previous"]
                    and digest(e) == event_id
                    and proof == mac(self.keys["execution"], "vm2:" + event_id),
                    "broken replay",
                )
                if self.pool:
                    grant = db.execute(
                        "SELECT grant FROM pool_ack WHERE event=?", (event_id,)
                    ).fetchone()
                    require(grant, "missing pool journal")
                    self._verify_pool(event_id, json.loads(grant[0]))
                previous = event_id
                require(
                    e["mandate"] in versions
                    and bool(e.get("book"))
                    == bool(
                        (versions[e["mandate"]].get("experiment") or {}).get(
                            "positions"
                        )
                    ),
                    "ledger version",
                )
                if e.get("book") is not None:
                    totals.update(
                        quantity=e["quantity"],
                        entry=e["entry"],
                        realized=e["realized"],
                        fees=str(D(totals["fees"]) + D(e["fee"])),
                    )
                    require(
                        portfolio.transition(
                            versions.get(e["mandate"], self.terms),
                            self.endowment,
                            prior,
                            e,
                            e["book"]["marks"],
                        )
                        == e["book"],
                        "portfolio mismatch",
                    )
                elif D(e["fill_quantity"]):
                    fill(totals, D(e["fill_quantity"]), D(e["fill_price"]), D(e["fee"]))
                require(
                    all(D(e[k]) == D(v) for k, v in totals.items())
                    and D(e["net"])
                    == D(e["realized"]) - D(e["fees"]) - D(e["funding"]),
                    "ledger mismatch",
                )
                prior = e
            require(not D(s["remaining"]), "working order")
            if (
                shutdown
                and db.execute(
                    "SELECT 1 FROM sqlite_master WHERE name='paper_risk'"
                ).fetchone()
            ):
                require(
                    not db.execute(
                        "SELECT 1 FROM paper_risk r WHERE r.portfolio=? AND NOT EXISTS "
                        "(SELECT 1 FROM paper_events e WHERE e.portfolio=r.portfolio AND e.source=r.intent)",
                        (self.portfolio,),
                    ).fetchone(),
                    "unjournaled reservation",
                )
            if not s["sequence"]:
                return s
            if self.multi:
                # A protective drain may end on an older entry's intent.
                db.execute(
                    """INSERT OR IGNORE INTO paper_reconciled
                    SELECT source,event FROM paper_events WHERE portfolio=? AND source IN
                    (SELECT intent FROM paper_risk WHERE portfolio=?)""",
                    (self.portfolio, self.portfolio),
                )
            db.execute(
                "INSERT OR IGNORE INTO paper_reconciled VALUES(?,?)",
                (s["intent_id"], s["event_id"]),
            )
            db.execute(
                "INSERT OR IGNORE INTO paper_baselines VALUES(?)", (s["event_id"],)
            )
            require(
                not db.execute(
                    "SELECT 1 FROM paper_risk WHERE portfolio=? AND reservation IS NOT NULL AND intent NOT IN (SELECT intent FROM paper_reconciled)",
                    (self.portfolio,),
                ).fetchone(),
                "open reservation",
            )
            return s

    def seal(self, path, dataset_digest):
        s = self.reconcile()
        require(
            not portfolio.legs(s)
            and not D(s["quantity"])
            and s["sequence"]
            and not path.exists(),
            "not sealable",
        )
        journal = ProspectiveJournal(
            path,
            run_id=self.mandate,
            bindings={
                "candidate_digest": digest(self.policy),
                "dataset_digest": dataset_digest,
                "strategy_digest": digest(self.policy),
                "cost_model_digest": digest(self.env),
                "source_commit": self.policy["source_commit"],
            },
        )
        with transaction(self.path) as db:
            require(self._head(db) == s, "concurrent event")
            for (payload,) in db.execute(
                "SELECT payload FROM paper_events WHERE portfolio=? ORDER BY seq",
                (self.portfolio,),
            ):
                e = json.loads(payload)
                journal.append(
                    "fill" if D(e["fill_quantity"]) else e["kind"],
                    e | {"fee_cost": e["fee"]},
                    event_id=e["event_id"],
                    observed_at=instant(e["observed_ms"]).isoformat(),
                )
        return journal.seal()
