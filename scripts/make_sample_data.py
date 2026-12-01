"""Generate synthetic Data API v1 responses into sample_data/.

Every value is made up: people, emails (example.com), questions, articles and IDs.
The output is deterministic, so re-running produces identical data. Files are
gzip-compressed JSON in the same shape as an API response page.

    python scripts/make_sample_data.py
"""

from __future__ import annotations

import gzip
import json
import random
import string
import uuid
from datetime import datetime, timedelta
from pathlib import Path

OUT_DIR = Path(__file__).resolve().parent.parent / "sample_data"
START = datetime(2026, 9, 21)
DAYS = 56
# detail.agent_id and detail.agent_name exist only on interactions from this date (Data API release notes).
AGENT_FIELDS_FROM = datetime(2026, 10, 29)
USER_COUNT = 300
BASE62 = string.ascii_letters + string.digits
CONTEXT = "https://api.example.com/export/v1/records/$metadata#{entity}"
ASSISTANT_NAME = "Ava"
# Bots that serve Conversations API traffic, as detail.platform_name.
API_BOTS = [("Ava", 5), ("Ava for Intranet", 3), ("Ava Field App", 2)]
CHANNELS = [
    ("it-help", "slack", 5),
    ("hr-questions", "slack", 3),
    ("facilities", "msteams", 2),
    ("travel", "msteams", 1),
]
AUDIT_TYPES = [
    ("EXTERNAL_API", 40),
    ("HTTP_INGRESS_API", 15),
    ("AUTHENTICATION", 20),
    ("CONFIG_CHANGE", 8),
    ("PERMISSION_CHANGE", 4),
    ("AGENT_STUDIO_LOG", 10),
    ("USER_TOKEN_LOG", 3),
]

FIRST_NAMES = [
    "Alex", "Sam", "Jordan", "Taylor", "Morgan", "Casey", "Riley", "Jamie", "Avery", "Quinn",
    "Drew", "Rowan", "Sky", "Reese", "Emerson", "Hayden", "Parker", "Sage", "Blake", "Kendall",
]  # fmt: skip
LAST_NAMES = [
    "Lee", "Patel", "Garcia", "Kim", "Nguyen", "Smith", "Okafor", "Silva", "Novak", "Haddad",
    "Larsen", "Moreau", "Tanaka", "Rossi", "Kowalski", "Mensah", "Ibrahim", "Costa", "Brennan", "Weber",
]  # fmt: skip
LANGUAGES = [("en", 68), ("es", 10), ("fr", 8), ("de", 6), ("ja", 4), ("pt", 4)]
PLATFORMS = [("slack", 50), ("msteams", 35), ("movewebchat", 15)]

UNIVERSAL = ("AI Assistant", None)
ASSISTANTS = {
    "HR": ("Benefits Assistant", "7f1c2a9e-4b3d-4e8a-9c61-2d5f0b7a3e11"),
    "IT": ("IT Help Assistant", "3b9e6d10-8a2f-4c57-b1e4-90d7c2a5f6e8"),
    "Finance": ("Travel and Expense Assistant", "c42d81f7-1e9b-4a3c-8f65-5b0e7d2a9c34"),
}

# Used and served-but-not-used probabilities per plugin. The remainder is not served.
PLUGINS = {
    "Create Ticket": (0.62, 0.28),
    "Start Live Agent Chat": (0.70, 0.20),
    "Grant Software Access": (0.66, 0.18),
    "Update Approval Record": (0.72, 0.18),
    "PTO_Balance_Lookup": (0.86, 0.05),
    "Reset MFA Device": (0.42, 0.16),
    "Order Hardware": (0.52, 0.32),
    "Book Conference Room": (0.76, 0.14),
    "Expense Status Lookup": (0.60, 0.10),
    "Benefits Enrollment Helper": (0.48, 0.27),
}
ESCALATION_PLUGINS = {"Create Ticket", "Start Live Agent Chat"}

# Each topic: question phrasings, the plugins it routes to (with weights), and how well the
# knowledge base covers it (the chance a knowledge search is served).
TOPICS = {
    "IT": {
        "vpn": (
            ["How do I connect to the VPN from home?", "VPN keeps disconnecting every few minutes",
             "Which VPN profile should I use when traveling?", "vpn not working on my new laptop"],
            [("Knowledge Base", 8), ("Create Ticket", 2)], 0.85,
        ),
        "password_reset": (
            ["Reset my password", "I'm locked out of my account",
             "How often do I need to change my password?"],
            [("Knowledge Base", 5), ("Create Ticket", 1)], 0.9,
        ),
        "mfa": (
            ["I got a new phone and lost my authenticator", "Reset my MFA device",
             "MFA prompt never arrives on my phone"],
            [("Reset MFA Device", 7), ("Knowledge Base", 2), ("Start Live Agent Chat", 1)], 0.5,
        ),
        "software_access": (
            ["I need access to the design tool", "Can I get a license for the data visualization app?",
             "Request access to the analytics workspace", "How do I install the PDF editor?"],
            [("Grant Software Access", 7), ("Knowledge Base", 2)], 0.7,
        ),
        "laptop_hardware": (
            ["My laptop will not charge", "I need a new monitor", "My keyboard stopped working",
             "When am I eligible for a laptop refresh?"],
            [("Order Hardware", 5), ("Knowledge Base", 3), ("Create Ticket", 2)], 0.6,
        ),
        "email": (
            ["Is anyone else seeing email delays?", "How do I set up an out of office reply?",
             "My shared mailbox disappeared"],
            [("Knowledge Base", 6), ("Create Ticket", 2)], 0.75,
        ),
        "wifi": (
            ["What is the guest wifi password?", "Wifi on the fourth floor is very slow"],
            [("Knowledge Base", 6), ("Create Ticket", 1)], 0.8,
        ),
        "ticket_status": (
            ["What is the status of my ticket?", "Any update on my laptop request?", "Show my open tickets"],
            [("Create Ticket", 2), ("Start Live Agent Chat", 2), ("Knowledge Base", 1)], 0.3,
        ),
    },
    "HR": {
        "pto": (
            ["How many vacation days do I have left?", "How do I request time off?",
             "Do unused vacation days roll over?"],
            [("PTO_Balance_Lookup", 6), ("Knowledge Base", 3)], 0.85,
        ),
        "benefits": (
            ["When is open enrollment for benefits?", "How do I add my partner to my health plan?",
             "What dental plans do we offer?", "Change my benefits after a life event"],
            [("Benefits Enrollment Helper", 5), ("Knowledge Base", 4), ("Start Live Agent Chat", 1)], 0.65,
        ),
        "payroll": (
            ["How do I update my direct deposit?", "When is the next payday?", "My paycheck looks wrong"],
            [("Knowledge Base", 5), ("Start Live Agent Chat", 2)], 0.7,
        ),
        "parental_leave": (
            ["What is the parental leave policy?", "How do I apply for parental leave?"],
            [("Knowledge Base", 6), ("Start Live Agent Chat", 1)], 0.8,
        ),
        "performance_review": (
            ["When are performance reviews due?", "How do I write a self assessment?",
             "Where do I find my review from last year?"],
            [("Knowledge Base", 6)], 0.25,
        ),
        "onboarding": (
            ["What should I do in my first week?", "Where do I pick up my badge?"],
            [("Knowledge Base", 6)], 0.75,
        ),
    },
    "Finance": {
        "expenses": (
            ["How do I submit an expense report?", "What is the status of my expense report?",
             "Can I expense a home office chair?"],
            [("Expense Status Lookup", 5), ("Knowledge Base", 4)], 0.7,
        ),
        "travel": (
            ["What is the per diem for travel?", "Do I need approval before booking a flight?",
             "Which hotels are preferred in Chicago?"],
            [("Knowledge Base", 7)], 0.75,
        ),
        "corporate_card": (
            ["How do I apply for a corporate card?", "My corporate card was declined",
             "How do I report a lost corporate card?"],
            [("Knowledge Base", 5), ("Start Live Agent Chat", 2)], 0.2,
        ),
        "purchase_orders": (
            ["How do I raise a purchase order?", "Approve the pending purchase request"],
            [("Update Approval Record", 5), ("Knowledge Base", 3)], 0.6,
        ),
    },
    "Facilities": {
        "room_booking": (
            ["Book a room for 6 people tomorrow", "Find a quiet room for a call at 2pm",
             "Cancel my room booking for Friday"],
            [("Book Conference Room", 8), ("Knowledge Base", 1)], 0.6,
        ),
        "building_access": (
            ["My badge does not open the third floor", "How do I get building access for a visitor?"],
            [("Knowledge Base", 4), ("Create Ticket", 3)], 0.55,
        ),
        "parking": (
            ["How do I get a parking permit?", "Is there EV charging in the garage?"],
            [("Knowledge Base", 6)], 0.15,
        ),
        "maintenance": (
            ["The printer on floor 3 is jammed", "The kitchen sink is leaking",
             "It is too cold in the office"],
            [("Create Ticket", 5), ("Knowledge Base", 2)], 0.4,
        ),
    },
    "Legal": {
        "nda": (
            ["Where can I find the NDA template?", "Does this vendor need an NDA?"],
            [("Knowledge Base", 6), ("Start Live Agent Chat", 1)], 0.6,
        ),
    },
}  # fmt: skip
DOMAIN_WEIGHTS = {"IT": 46, "HR": 24, "Finance": 14, "Facilities": 12, "Legal": 4}

# Articles per topic: (title, chance of being cited when returned). Zero means returned but never cited.
ARTICLES = {
    "vpn": [("Connecting to the VPN", 0.8), ("VPN troubleshooting checklist", 0.6),
            ("VPN client 3.x setup (archived)", 0.0)],
    "password_reset": [("Resetting your password", 0.85), ("Password policy", 0.4)],
    "mfa": [("Setting up multi-factor authentication", 0.5)],
    "software_access": [("Requesting software access", 0.7), ("Approved software catalog", 0.4)],
    "laptop_hardware": [("Laptop power troubleshooting", 0.6), ("Hardware refresh policy", 0.5),
                        ("Peripheral ordering guide", 0.3)],
    "email": [("Email delivery delays", 0.6), ("Setting an out of office reply", 0.8),
              ("Mail client legacy settings", 0.0)],
    "wifi": [("Office wifi networks", 0.8)],
    "ticket_status": [("Checking ticket status", 0.3)],
    "pto": [("Paid time off policy", 0.75), ("Requesting time off", 0.7)],
    "benefits": [("Benefits enrollment guide", 0.6), ("Qualifying life events", 0.5),
                 ("2025 benefits summary (outdated)", 0.0)],
    "payroll": [("Updating payroll details", 0.7), ("Pay schedule", 0.8)],
    "parental_leave": [("Parental leave policy", 0.85)],
    "performance_review": [("Performance review timeline", 0.2)],
    "onboarding": [("New hire checklist", 0.7), ("Badge pickup", 0.6)],
    "expenses": [("Expense reporting guide", 0.7), ("Expense policy", 0.5)],
    "travel": [("Travel policy", 0.7), ("Per diem rates", 0.8), ("Preferred hotels", 0.4)],
    "corporate_card": [("Corporate card program", 0.2)],
    "purchase_orders": [("Purchasing guide", 0.6)],
    "room_booking": [("Meeting room booking", 0.7)],
    "building_access": [("Building access and visitors", 0.6)],
    "parking": [("Parking permits (archived)", 0.0)],
    "maintenance": [("Reporting a facilities issue", 0.6)],
    "nda": [("NDA templates and process", 0.75)],
}  # fmt: skip

TICKET_FORM = "File IT Ticket"
LIVE_AGENT_FORM = "Live Agent chat request"
UNHELPFUL_COMMENTS = [
    "This did not answer my question",
    "Link was out of date",
    "Too generic",
    "I needed a person, not an article",
    "The steps did not work on my laptop",
]
CSAT_COMMENTS = ["Quick and helpful", "Could not find what I needed", "Saved me a call", "Too many steps"]


def slug(text: str) -> str:
    return "".join(c if c.isalnum() else "-" for c in text.lower()).strip("-").replace("--", "-")


class Generator:
    def __init__(self, seed: int = 20261119):
        self.rng = random.Random(seed)
        self.users: list[dict] = []
        self.profiles: dict[str, dict] = {}
        self.conversations: list[dict] = []
        self.interactions: list[dict] = []
        self.plugin_calls: list[dict] = []
        self.plugin_resources: list[dict] = []
        self.audit_logs: list[dict] = []
        self.channel_ids = {
            name: "C" + "".join(self.rng.choice(BASE62) for _ in range(9)) for name, _, _ in CHANNELS
        }
        self.user_times: dict[str, list[datetime]] = {}
        self.articles = {
            topic: [
                {
                    "name": title,
                    "cite_rate": rate,
                    "url": f"https://kb.example.com/articles/{slug(title)}",
                    "external_resource_id": f"KB{10000 + n * 37 + i:05d}",
                }
                for i, (title, rate) in enumerate(items)
            ]
            for n, (topic, items) in enumerate(ARTICLES.items())
        }

    def rid(self, n: int = 12) -> str:
        return "".join(self.rng.choice(BASE62) for _ in range(n))

    def pick(self, weighted: list[tuple[str, int]]) -> str:
        return self.rng.choices([v for v, _ in weighted], weights=[w for _, w in weighted])[0]

    @staticmethod
    def ts(value: datetime) -> str:
        return value.strftime("%Y-%m-%dT%H:%M:%S.") + f"{value.microsecond // 1000:03d}Z"

    def lut(self, value: datetime) -> str:
        day = value.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
        return self.ts(day + timedelta(hours=3, minutes=41, seconds=self.rng.randint(0, 59)))

    def make_users(self) -> None:
        for n in range(1, USER_COUNT + 1):
            user = {
                "id": str(10**19 + self.rng.randint(0, 10**18)),
                "first_name": self.rng.choice(FIRST_NAMES),
                "last_name": self.rng.choice(LAST_NAMES),
                "email_addr": f"user{n:03d}@example.com",
                "user_preferred_language": self.pick(LANGUAGES),
                "access_to_bot": n <= USER_COUNT - 15,
                "external_ids": [
                    {
                        "connector_name": "servicenow",
                        "external_id": uuid.UUID(int=self.rng.getrandbits(128)).hex,
                        "source": "SNOW",
                    }
                ],
            }
            self.users.append(user)
            starts_late = self.rng.random() < 0.55
            self.profiles[user["id"]] = {
                "start": self.rng.randint(1, DAYS - 3) if starts_late else 0,
                "stop": self.rng.randint(10, DAYS) if self.rng.random() < 0.15 else DAYS,
                "rate": min(0.4, self.rng.lognormvariate(-2.0, 0.7)),
                "platform": self.pick(PLATFORMS),
                "home_domain": self.pick(list(DOMAIN_WEIGHTS.items())),
            }

    def platform_for(self, user: dict) -> str:
        if self.rng.random() < 0.85:
            return self.profiles[user["id"]]["platform"]
        return self.pick(PLATFORMS)

    def interaction(self, conv: dict, user: dict, when: datetime, **fields) -> dict:
        detail = fields.pop("detail", {})
        detail.setdefault("platform_name", conv.get("_bot", ASSISTANT_NAME))
        agent = fields.pop("agent", None)
        if agent is not None and when >= AGENT_FIELDS_FROM:
            detail["agent_name"], detail["agent_id"] = agent
        row = {
            "id": self.rid(),
            "conversation_id": conv["id"],
            "user_id": user["id"],
            "parent_interaction_id": fields.pop("parent", None),
            "actor": fields.pop("actor", "user"),
            "label": fields.pop("label", None),
            "type": fields.pop("type"),
            "platform": conv["_platform"],
            "detail": detail,
            "created_time": self.ts(when),
            "last_updated_time": self.lut(when),
        }
        self.interactions.append(row)
        if row["actor"] == "user":
            self.user_times.setdefault(user["id"], []).append(when)
        return row

    def bot(self, conv, user, when, parent, agent, text) -> dict:
        return self.interaction(
            conv,
            user,
            when,
            actor="bot",
            parent=parent,
            agent=agent,
            type="INTERACTION_TYPE_BOT_MESSAGE",
            detail={"content": text},
        )

    def conversation(self, user: dict, when: datetime, route: str, **fields) -> dict:
        conv = {
            "id": self.rid(),
            "user_id": user["id"],
            "route": route,
            "primary_domain": fields.get("primary_domain"),
            "type": fields.get("type"),
            "detail": fields.get("detail"),
            "created_time": self.ts(when),
            "last_updated_time": self.lut(when),
            "_platform": fields.get("platform") or self.platform_for(user),
        }
        if fields.get("bot"):
            conv["_bot"] = fields["bot"]
        self.conversations.append(conv)
        return conv

    def plugin_call(self, turn: dict, name: str, when: datetime, outcome: str) -> dict:
        call = {
            "id": self.rid(),
            "conversation_id": turn["conversation_id"],
            "interaction_id": turn["id"],
            "user_id": turn["user_id"],
            "plugin_name": name,
            "served": outcome in ("used", "served_not_used"),
            "used": outcome == "used",
            "created_time": self.ts(when),
            "plugin_update_time": self.ts(when + timedelta(seconds=self.rng.randint(1, 90))),
            "last_updated_time": self.lut(when),
        }
        self.plugin_calls.append(call)
        return call

    def resource(self, call: dict, rtype: str, detail: dict, cited: bool, when: datetime) -> None:
        self.plugin_resources.append(
            {
                "id": self.rid(),
                "resource_id": self.rid(16),
                "conversation_id": call["conversation_id"],
                "interaction_id": call["interaction_id"],
                "plugin_call_id": call["id"],
                "user_id": call["user_id"],
                "cited": cited,
                "type": rtype,
                "detail": detail,
                "created_time": self.ts(when),
                "last_updated_time": self.lut(when),
            }
        )

    def outcome(self, used: float, served_not_used: float) -> str:
        roll = self.rng.random()
        if roll < used:
            return "used"
        if roll < used + served_not_used:
            return "served_not_used"
        return "not_served"

    def form(self, conv, user, shown_by, agent, when, label, form_name) -> None:
        # Form submissions point at the bot message that showed the form, not the user turn.
        self.interaction(
            conv,
            user,
            when,
            parent=shown_by["id"],
            agent=agent,
            type="INTERACTION_TYPE_UIFORM_SUBMISSION",
            label=label,
            detail={"detail": form_name},
        )

    def ask(
        self, conv: dict, user: dict, when: datetime, domain: str, topic: str, agent, question=None
    ) -> datetime:
        questions, routes, coverage = TOPICS[domain][topic]
        turn = self.interaction(
            conv,
            user,
            when,
            type="INTERACTION_TYPE_FREE_TEXT",
            agent=agent,
            detail={"content": question or self.rng.choice(questions), "domain": domain, "entity": topic},
        )
        plugin = self.pick(routes)
        t = when + timedelta(seconds=2)
        if plugin == "Knowledge Base" and self.rng.random() < 0.2:
            plugin = "Enterprise Search"
        if plugin in ("Knowledge Base", "Enterprise Search"):
            failed, reply = self.knowledge(conv, user, turn, plugin, topic, coverage, agent, t)
            if failed and plugin == "Knowledge Base" and self.rng.random() < 0.3:
                t += timedelta(seconds=4)
                failed, reply = self.knowledge(
                    conv, user, turn, "Enterprise Search", topic, coverage, agent, t
                )
        else:
            failed, reply = self.action(conv, user, turn, plugin, agent, t)
        self.feedback(conv, user, turn, reply, agent, t + timedelta(seconds=40), failed)
        return t + timedelta(seconds=self.rng.randint(30, 240))

    def knowledge(self, conv, user, turn, plugin, topic, coverage, agent, t) -> tuple[bool, dict]:
        articles = self.articles.get(topic, [])
        served = articles and self.rng.random() < coverage
        call = self.plugin_call(turn, plugin, t, "used" if served else "not_served")
        if not served:
            text = "I could not find an answer to that. Would you like to file a ticket?"
            bot = self.bot(conv, user, t + timedelta(seconds=3), turn["id"], agent, text)
            roll = self.rng.random()
            if roll < 0.25:
                self.form(conv, user, bot, agent, t + timedelta(seconds=60), "handoff", TICKET_FORM)
            elif roll < 0.35:
                self.form(conv, user, bot, agent, t + timedelta(seconds=60), "handoff", LIVE_AGENT_FORM)
            return True, bot
        if self.rng.random() < 0.08:
            bot = self.bot(
                conv,
                user,
                t + timedelta(seconds=3),
                turn["id"],
                agent,
                "I searched but have nothing to share yet.",
            )
            return True, bot
        returned = self.rng.sample(articles, k=min(len(articles), self.rng.choice([1, 2, 2, 3])))
        any_cited = False
        for article in returned:
            cited = self.rng.random() < article["cite_rate"]
            any_cited |= cited
            self.resource(
                call,
                "RESOURCE_TYPE_KNOWLEDGE",
                {
                    "external_resource_id": article["external_resource_id"],
                    "name": article["name"],
                    "url": article["url"],
                    "snippet": f"Summary of {article['name'].lower()}.",
                    "domain": turn["detail"]["domain"],
                },
                cited,
                t,
            )
        cited_names = [a["name"] for a in returned]
        reply = f"Here is what I found in {cited_names[0]}." if any_cited else "These articles may help."
        bot = self.bot(conv, user, t + timedelta(seconds=3), turn["id"], agent, reply)
        if any_cited and self.rng.random() < 0.3:
            self.interaction(
                conv,
                user,
                t + timedelta(seconds=25),
                parent=turn["id"],
                agent=agent,
                type="INTERACTION_TYPE_LINK_CLICK",
                detail={"resource_id": returned[0]["url"], "type": "RESOURCE_TYPE_KNOWLEDGE"},
            )
        if not any_cited and self.rng.random() < 0.15:
            self.form(conv, user, bot, agent, t + timedelta(seconds=60), "handoff", TICKET_FORM)
        return not any_cited, bot

    def action(self, conv, user, turn, plugin, agent, t) -> tuple[bool, dict]:
        used, snu = PLUGINS[plugin]
        outcome = self.outcome(used, snu)
        call = self.plugin_call(turn, plugin, t, outcome)
        domain = turn["detail"]["domain"]
        if plugin == "Create Ticket":
            reply = (
                "I opened a ticket for you." if outcome == "used" else "Fill in the form to open a ticket."
            )
        elif plugin == "Start Live Agent Chat":
            reply = "Connecting you with an agent." if outcome != "not_served" else "No agents are available."
        elif outcome == "not_served":
            reply = "Something went wrong while I was working on that."
        elif outcome == "served_not_used":
            reply = f"I can help with that using {plugin}. Confirm to continue."
        else:
            reply = "Done. Anything else?"
        bot = self.bot(conv, user, t + timedelta(seconds=3), turn["id"], agent, reply)
        if plugin == "Create Ticket" and outcome == "used":
            self.resource(
                call,
                "RESOURCE_TYPE_TICKET",
                {
                    "ticket_type": "Incident",
                    "source": "SNOW",
                    "url": "https://itsm.example.com/ticket/" + self.rid(8),
                    "domain": domain,
                },
                True,
                t,
            )
            if self.rng.random() < 0.3:
                self.interaction(
                    conv,
                    user,
                    t + timedelta(seconds=50),
                    parent=bot["id"],
                    agent=agent,
                    type="INTERACTION_TYPE_UIFORM_SUBMISSION",
                    label="file_ticket",
                    detail={
                        "resource_id": self.rid(16),
                        "type": "RESOURCE_TYPE_FORM",
                        "detail": "INC" + str(self.rng.randint(1000000, 9999999)),
                    },
                )
            else:
                self.form(conv, user, bot, agent, t + timedelta(seconds=40), "handoff", TICKET_FORM)
        elif plugin == "Start Live Agent Chat" and outcome == "used":
            self.resource(call, "RESOURCE_TYPE_HANDOFF", {"external_system": "servicenow"}, True, t)
            self.form(conv, user, bot, agent, t + timedelta(seconds=30), "handoff", LIVE_AGENT_FORM)
        if plugin not in ESCALATION_PLUGINS and outcome == "used":
            self.interaction(
                conv,
                user,
                t + timedelta(seconds=15),
                parent=bot["id"],
                agent=agent,
                type="INTERACTION_TYPE_BUTTON_CLICK",
                detail={"content": "Confirm"},
            )
        if plugin not in ESCALATION_PLUGINS and outcome != "used" and self.rng.random() < 0.3:
            name = TICKET_FORM if self.rng.random() < 0.6 else LIVE_AGENT_FORM
            self.form(conv, user, bot, agent, t + timedelta(seconds=70), "handoff", name)
        return outcome != "used", bot

    def feedback(self, conv, user, turn, reply, agent, t, failed: bool) -> None:
        roll = self.rng.random()
        unhelpful_rate = 0.65 if failed else 0.18
        if roll < 0.1:
            rating = "UNHELPFUL" if self.rng.random() < unhelpful_rate else "HELPFUL"
            detail = {"detail": rating}
            if rating == "UNHELPFUL" and self.rng.random() < 0.6:
                detail["content"] = self.rng.choice(UNHELPFUL_COMMENTS)
            self.interaction(
                conv,
                user,
                t,
                parent=reply["id"],
                agent=agent,
                type="INTERACTION_TYPE_UIFORM_SUBMISSION",
                label="feedback",
                detail=detail,
            )
        elif roll < 0.2:
            rating = "UNHELPFUL" if self.rng.random() < unhelpful_rate else "HELPFUL"
            self.interaction(
                conv,
                user,
                t,
                parent=turn["id"],
                agent=agent,
                type="INTERACTION_TYPE_LINK_CLICK",
                detail={"resource_id": rating, "type": "RESOURCE_TYPE_INTERNAL_LINK"},
            )

    def choose_topic(self, user: dict) -> tuple[str, str]:
        home = self.profiles[user["id"]]["home_domain"]
        domain = home if self.rng.random() < 0.4 else self.pick(list(DOMAIN_WEIGHTS.items()))
        return domain, self.rng.choice(list(TOPICS[domain]))

    def dm_conversation(self, user: dict, when: datetime) -> None:
        domain, topic = self.choose_topic(user)
        if self.rng.random() < 0.14:
            conv = self.conversation(
                user,
                when,
                "DM",
                primary_domain=domain,
                platform="conversationsrestapi",
                bot=self.pick(API_BOTS),
            )
        else:
            conv = self.conversation(user, when, "DM", primary_domain=domain)
        agent = ASSISTANTS[domain] if domain in ASSISTANTS and self.rng.random() < 0.45 else UNIVERSAL
        if self.rng.random() < 0.04:
            ext = self.rng.choice(["png", "pdf", "docx"])
            self.interaction(
                conv,
                user,
                when,
                type="INTERACTION_TYPE_CONTENT_UPLOAD",
                agent=agent,
                detail={"content": f"attachment.{ext}", "file_types": [ext]},
            )
            when += timedelta(seconds=5)
        for n in range(self.rng.choice([1, 1, 1, 2, 2, 3])):
            if n:
                topic = self.rng.choice(list(TOPICS[domain]))
            when = self.ask(conv, user, when, domain, topic, agent)

    def channel_conversation(self, user: dict, when: datetime, route: str) -> None:
        domain, topic = self.choose_topic(user)
        question = self.rng.choice(TOPICS[domain][topic][0])
        if route == "Channel":
            name = self.pick([(n, w) for n, _, w in CHANNELS])
            platform = next(p for n, p, _ in CHANNELS if n == name)
            conv = self.conversation(
                user,
                when,
                route,
                primary_domain=domain,
                platform=platform,
                type="CONVERSATION_TYPE_CHANNEL_INTERCEPTION",
                detail={"channel_id": self.channel_ids[name], "channel_name": name, "content": question},
            )
        else:
            conv = self.conversation(
                user,
                when,
                route,
                primary_domain=domain,
                type="CONVERSATION_TYPE_TICKET_INTERCEPTION",
                detail={"ticket_id": "INC" + str(self.rng.randint(1000000, 9999999)), "content": question},
            )
        self.ask(conv, user, when, domain, topic, UNIVERSAL, question=question)

    def audit_events(self, base: datetime, weekend: bool) -> None:
        for _ in range(self.rng.randint(3, 8) if weekend else self.rng.randint(20, 40)):
            when = base + timedelta(seconds=self.rng.randint(0, 86399))
            kind = self.pick(AUDIT_TYPES)
            if kind in ("EXTERNAL_API", "HTTP_INGRESS_API"):
                status = self.rng.choices(["200", "201", "401", "429", "500"], weights=[80, 8, 4, 4, 4])[0]
                data = {
                    "request_uri": self.rng.choice(
                        [
                            "https://itsm.example.com/api/now/table/incident",
                            "https://hr.example.com/api/v2/balances",
                            "https://chat.example.com/api/messages",
                        ]
                    ),
                    "request_method": self.rng.choice(["GET", "POST"]),
                    "response_status_code": status,
                    "execution_time_ms": self.rng.randint(40, 2400),
                }
                severity = "ERROR" if status[0] in "45" else "INFO"
            elif kind == "AUTHENTICATION":
                ok = self.rng.random() < 0.93
                data = {
                    "user_id": self.rng.choice(self.users)["id"],
                    "result": "SUCCESS" if ok else "FAILURE",
                }
                severity = "INFO" if ok else "ERROR"
            else:
                data = {"actor_email": f"admin{self.rng.randint(1, 4)}@example.com", "object": kind.lower()}
                severity = "INFO"
            self.audit_logs.append(
                {
                    "id": str(uuid.UUID(int=self.rng.getrandbits(128))),
                    "created_time": self.ts(when),
                    "ingested_time": self.ts(when + timedelta(seconds=self.rng.randint(5, 600))),
                    "type": kind,
                    "severity": severity,
                    "source": "MOVEWORKS",
                    "data": data,
                }
            )

    def notification(self, user: dict, when: datetime, kind: str) -> None:
        detail = None
        text = "You have a new notification."
        if kind == "TICKET_UPDATE":
            detail = {"ticket_id": "INC" + str(self.rng.randint(1000000, 9999999))}
            text = "Your ticket was updated."
        elif kind == "COMMS":
            detail = {"campaign_id": "c-" + self.rid(6), "campaign_name": "Security awareness week"}
            text = "Security awareness week starts Monday."
        elif kind == "APPROVAL_REQUEST":
            detail = {"type": "Request", "source": "SNOW", "domain": "IT"}
            text = "A request is waiting for your approval."
        elif kind == "CSAT":
            text = "How would you rate your experience with the assistant this week?"
        conv = self.conversation(
            user, when, "Notification", type=f"CONVERSATION_TYPE_{kind}_NOTIFICATION", detail=detail
        )
        msg = self.interaction(
            conv, user, when, actor="bot", type="INTERACTION_TYPE_BOT_MESSAGE", detail={"content": text}
        )
        if self.rng.random() >= (0.55 if kind == "CSAT" else 0.4):
            return
        t = when + timedelta(minutes=self.rng.randint(1, 240))
        if kind == "CSAT":
            for _ in range(self.rng.choice([1, 1, 1, 2])):
                rating = self.rng.choices(["5", "4", "3", "2", "1"], weights=[38, 30, 14, 10, 8])[0]
                self.interaction(
                    conv,
                    user,
                    t,
                    parent=msg["id"],
                    type="INTERACTION_TYPE_BUTTON_CLICK",
                    detail={"content": rating},
                )
                t += timedelta(minutes=1)
            if self.rng.random() < 0.3:
                self.interaction(
                    conv,
                    user,
                    t,
                    parent=msg["id"],
                    type="INTERACTION_TYPE_UIFORM_SUBMISSION",
                    label="mw_form",
                    detail={"detail": "CSAT Feedback", "content": self.rng.choice(CSAT_COMMENTS)},
                )
        else:
            label = "Approve" if kind == "APPROVAL_REQUEST" else "View details"
            self.interaction(
                conv,
                user,
                t,
                parent=msg["id"],
                type="INTERACTION_TYPE_BUTTON_CLICK",
                detail={"content": label},
            )

    def build(self) -> None:
        self.make_users()
        with_access = [u for u in self.users if u["access_to_bot"]]
        for day in range(DAYS):
            base = START + timedelta(days=day)
            weekend = base.weekday() >= 5
            active = [
                u
                for u in with_access
                if self.profiles[u["id"]]["start"] <= day < self.profiles[u["id"]]["stop"]
            ]
            for user in active:
                rate = self.profiles[user["id"]]["rate"] * (0.12 if weekend else 1.0)
                if self.rng.random() < rate:
                    when = base + timedelta(seconds=self.rng.randint(7 * 3600, 20 * 3600))
                    self.dm_conversation(user, when)
            if not weekend:
                for route, chance in (("Channel", 0.8), ("Ticket", 0.6)):
                    if self.rng.random() < chance:
                        when = base + timedelta(seconds=self.rng.randint(9 * 3600, 17 * 3600))
                        self.channel_conversation(self.rng.choice(active), when, route)
                for _ in range(self.rng.randint(2, 5)):
                    when = base + timedelta(seconds=self.rng.randint(7 * 3600, 18 * 3600))
                    kind = self.pick([("TICKET_UPDATE", 5), ("APPROVAL_REQUEST", 2), ("COMMS", 1)])
                    self.notification(self.rng.choice(active), when, kind)
            self.audit_events(base, weekend)
            if base.weekday() == 3:
                for user in self.rng.sample(active, k=min(len(active), 25)):
                    when = base + timedelta(seconds=self.rng.randint(10 * 3600, 11 * 3600))
                    self.notification(user, when, "CSAT")

        last_day = START + timedelta(days=DAYS)
        for user in self.users:
            times = self.user_times.get(user["id"])
            user["first_interaction_time"] = self.ts(min(times)) if times else None
            user["latest_interaction_time"] = self.ts(max(times)) if times else None
            user["last_updated_time"] = self.lut(last_day)

    def payloads(self) -> dict[str, dict]:
        for conv in self.conversations:
            conv.pop("_platform", None)
            conv.pop("_bot", None)
        entities = {
            "conversations": self.conversations,
            "interactions": self.interactions,
            "plugin-calls": self.plugin_calls,
            "plugin-resources": self.plugin_resources,
            "users": self.users,
            "audit-logs": self.audit_logs,
        }
        out = {}
        for name, rows in entities.items():
            rows.sort(key=lambda r: (r.get("created_time") or "", r["id"]))
            out[name] = {"@odata.context": CONTEXT.format(entity=name), "value": rows}
        return out

    def write(self, out_dir: Path) -> dict[str, int]:
        out_dir.mkdir(parents=True, exist_ok=True)
        counts = {}
        for name, payload in self.payloads().items():
            data = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
            with open(out_dir / f"{name}.json.gz", "wb") as raw:
                with gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as gz:
                    gz.write(data)
            counts[name] = len(payload["value"])
        return counts


def main() -> None:
    gen = Generator()
    gen.build()
    for name, count in gen.write(OUT_DIR).items():
        print(f"{name}: {count} rows")


if __name__ == "__main__":
    main()
