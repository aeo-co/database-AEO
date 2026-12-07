"""
Data-quality rules for AI-visibility checks.

Three jobs:

1. check_api_row() rejects rows from an automation (n8n) that must never
   reach the table: an empty or junk AI response (stored, it would count
   as a false 0 score), an unknown platform, or a date that can't be this
   run's. The endpoint answers 422, so the n8n node fails and its
   "Retry On Fail" / error branch can act on it.

2. quality_flags() tags rows that are stored but worth a second look:
   the AI asked a clarifying question instead of answering, a very short
   answer, more brands than the sheet's 10 mention columns could hold,
   or a score/position that don't agree. Every ingest path sets them.

3. weekly_completeness() lists, per client, the queries that a platform
   is missing in a given week (Mon-Sun), plus the rejected attempts, so
   an n8n step at the end of the run can re-send exactly those.
"""
import re
from datetime import date, timedelta

PLATFORMS = ("chatgpt", "perplexity", "google_ai_mode")

# A real answer to one of our prompts is never this short.
MIN_OUTPUT_CHARS = 40
# Shorter than this is stored but flagged.
SHORT_OUTPUT_CHARS = 300
# How far back / ahead an automation's check_date may be. Older data
# goes through the file upload instead.
MAX_DAYS_BACK = 14
MAX_DAYS_AHEAD = 1
# The n8n sheet has 10 "Mention N" columns.
MENTION_COLUMNS = 10

# Responses that are an error or a placeholder, not an AI answer.
JUNK_PATTERNS = [
    (re.compile(r"^\s*(undefined|null|none|nan|\[object object\]|\{\s*\}|\[\s*\])\s*$", re.I), "placeholder"),
    (re.compile(r"please sign in or enable saving activity", re.I), "google_signin_wall"),
    (re.compile(r'^\s*\{\s*"(error|message|code)"', re.I), "api_error_json"),
    (re.compile(r"^\s*(error|request failed|timeout|timed out|rate limit|too many requests|"
                r"internal server error|bad gateway|service unavailable)\b", re.I), "api_error_text"),
]
CLARIFYING_RE = re.compile(
    r"^\W*(do you mean|did you mean|could you clarify|can you clarify|could you (please )?(share|tell me)|"
    r"i.m not sure what you mean|which (one|context|kind|type) (do|are) you|"
    r"what (city|location|area|zip)|i need (your|a bit more|more) (location|context|details|info))",
    re.I,
)


class RejectedRow(ValueError):
    """Raised for a row that must not be stored. `code` is machine-readable
    (n8n can branch on it), str() is the human explanation."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


def check_api_row(platform: str, check_date: date, raw_output, today: date | None = None) -> None:
    today = today or date.today()
    if platform not in PLATFORMS:
        raise RejectedRow("unknown_platform",
                          f"platform '{platform}' is not one of {', '.join(PLATFORMS)}")
    if check_date > today + timedelta(days=MAX_DAYS_AHEAD):
        raise RejectedRow("date_in_future", f"check_date {check_date} is in the future")
    if check_date < today - timedelta(days=MAX_DAYS_BACK):
        raise RejectedRow("date_too_old",
                          f"check_date {check_date} is more than {MAX_DAYS_BACK} days ago; "
                          "upload older data as a file instead")
    text = (raw_output or "").strip()
    if not text:
        raise RejectedRow("empty_response", "raw_output is empty: the AI call failed or timed out, retry it")
    for pattern, code in JUNK_PATTERNS:
        if pattern.search(text[:300]):
            raise RejectedRow(code, f"raw_output is not an AI answer ({code}): {text[:120]!r}")
    if len(text) < MIN_OUTPUT_CHARS:
        raise RejectedRow("response_too_short",
                          f"raw_output is only {len(text)} characters: {text!r}")


def quality_flags(raw_output, mentions, visibility_score, total_brands, brand_position) -> list[str]:
    flags = []
    text = (raw_output or "").strip()
    if not text:
        flags.append("empty_response")
    else:
        if CLARIFYING_RE.search(text[:200]):
            flags.append("clarifying_question")
        if len(text) < SHORT_OUTPUT_CHARS:
            flags.append("short_output")
    n_mentions = len(mentions or [])
    if total_brands is not None and n_mentions >= MENTION_COLUMNS and total_brands > n_mentions:
        flags.append("mentions_capped")
    if brand_position and total_brands and brand_position > total_brands:
        flags.append("position_gt_total")
    if visibility_score and visibility_score > 0 and not brand_position:
        flags.append("score_without_position")
    if brand_position and not visibility_score:
        flags.append("position_without_score")
    return flags


def week_bounds(day: date) -> tuple[date, date]:
    start = day - timedelta(days=day.weekday())
    return start, start + timedelta(days=6)


def log_reject(cur, *, client, platform, check_date, query_text, raw_output, code, detail):
    cur.execute(
        """INSERT INTO ai_visibility_rejects
               (client, platform, check_date, query_text, reason, detail, raw_len)
           VALUES (%s, %s, %s, %s, %s, %s, %s)""",
        (client, platform, check_date, query_text, code, detail[:500],
         len(raw_output or "")),
    )


def weekly_completeness(cur, week: date | None = None, client_slug: str | None = None) -> dict:
    """Which queries each platform is missing in the week containing `week`.

    A client's expected query set is every query it has on any platform
    that week, so a query that failed on ChatGPT but worked on Perplexity
    shows up as missing on ChatGPT. Clients that had checks the week
    before but none this week are listed in `absent_clients`.
    """
    start, end = week_bounds(week or date.today())
    params = {"start": start, "end": end, "slug": client_slug}
    cur.execute(
        """SELECT c.name, c.slug, a.platform, a.query_hash, a.query_text, a.quality_flags
             FROM ai_visibility_checks a JOIN clients c ON c.id = a.client_id
            WHERE a.check_date BETWEEN %(start)s AND %(end)s
              AND (%(slug)s::text IS NULL OR c.slug = %(slug)s)""",
        params,
    )
    clients: dict[str, dict] = {}
    for r in cur.fetchall():
        cl = clients.setdefault(r["slug"], {"client": r["name"], "slug": r["slug"],
                                            "queries": {}, "have": {p: set() for p in PLATFORMS},
                                            "flagged": 0})
        cl["queries"].setdefault(r["query_hash"], r["query_text"])
        if r["platform"] in cl["have"]:
            cl["have"][r["platform"]].add(r["query_hash"])
        if r["quality_flags"]:
            cl["flagged"] += 1

    # Last reject per client/platform/query this week, to explain a gap.
    cur.execute(
        """SELECT DISTINCT ON (lower(client), platform, lower(btrim(query_text)))
                  client, platform, query_text, reason, received_at
             FROM ai_visibility_rejects
            WHERE check_date BETWEEN %(start)s AND %(end)s
            ORDER BY lower(client), platform, lower(btrim(query_text)), received_at DESC""",
        params,
    )
    rejects = {}
    for r in cur.fetchall():
        key = (re.sub(r"[^a-z0-9]", "", r["client"].lower()), r["platform"], r["query_text"].strip().lower())
        rejects[key] = {"reason": r["reason"], "at": r["received_at"].isoformat()}

    out_clients, total_missing = [], 0
    for slug, cl in sorted(clients.items()):
        flat = re.sub(r"[^a-z0-9]", "", cl["client"].lower())
        missing = []
        for p in PLATFORMS:
            for h in cl["queries"].keys() - cl["have"][p]:
                q = cl["queries"][h]
                missing.append({"client": cl["client"], "platform": p, "query_text": q,
                                "last_reject": rejects.get((flat, p, q.strip().lower()))})
        total_missing += len(missing)
        out_clients.append({
            "client": cl["client"], "slug": slug,
            "expected_per_platform": len(cl["queries"]),
            "per_platform": {p: len(cl["have"][p]) for p in PLATFORMS},
            "flagged_rows": cl["flagged"],
            "missing": missing,
        })

    prev_start = start - timedelta(days=7)
    cur.execute(
        """SELECT DISTINCT c.name, c.slug FROM ai_visibility_checks a JOIN clients c ON c.id = a.client_id
            WHERE a.check_date BETWEEN %(prev)s AND %(prev_end)s
              AND (%(slug)s::text IS NULL OR c.slug = %(slug)s)
              AND NOT EXISTS (SELECT 1 FROM ai_visibility_checks b
                               WHERE b.client_id = a.client_id
                                 AND b.check_date BETWEEN %(start)s AND %(end)s)
            ORDER BY 1""",
        {**params, "prev": prev_start, "prev_end": prev_start + timedelta(days=6)},
    )
    absent = [dict(r) for r in cur.fetchall()]
    return {
        "week_start": str(start), "week_end": str(end),
        "complete": total_missing == 0 and not absent,
        "missing_total": total_missing,
        "absent_clients": absent,
        "clients": out_clients,
        # flat list, ready for an n8n loop that re-sends each one
        "missing": [m for c in out_clients for m in c["missing"]],
    }


def quality_report(cur, client_slug: str, week: date | None = None) -> dict:
    """Everything the dashboard's data-quality view shows for one client and
    one week: completeness per platform, the missing checks, rows tagged
    with quality_flags, refused rows, plus a one-line status of every other
    client that week. `week` defaults to the latest week that has checks."""
    cur.execute(
        """SELECT DISTINCT date_trunc('week', check_date)::date AS wk
             FROM ai_visibility_checks
            WHERE check_date >= current_date - 63
            ORDER BY 1 DESC"""
    )
    weeks = [r["wk"] for r in cur.fetchall()]
    if week is None:
        week = weeks[0] if weeks else date.today()
    start, end = week_bounds(week)

    everyone = weekly_completeness(cur, start)
    mine = next((c for c in everyone["clients"] if c["slug"] == client_slug), None)

    cur.execute(
        """SELECT a.platform, a.query_text, a.quality_flags, a.visibility_score,
                  a.brand_position, a.total_brands
             FROM ai_visibility_checks a JOIN clients c ON c.id = a.client_id
            WHERE c.slug = %s AND a.check_date BETWEEN %s AND %s
              AND a.quality_flags <> '{}'
            ORDER BY a.platform, a.query_text""",
        (client_slug, start, end),
    )
    flagged = cur.fetchall()

    # Refused rows carry the client name n8n sent, so match it the way the
    # endpoint does: name or alias with case, spaces and punctuation removed.
    cur.execute(
        """WITH keys AS (
               SELECT regexp_replace(lower(name), '[^a-z0-9]', '', 'g') AS k FROM clients WHERE slug = %s
               UNION SELECT a.alias FROM client_aliases a JOIN clients c ON c.id = a.client_id WHERE c.slug = %s)
           SELECT r.received_at, r.platform, r.query_text, r.reason, r.detail
             FROM ai_visibility_rejects r
            WHERE r.check_date BETWEEN %s AND %s
              AND regexp_replace(lower(r.client), '[^a-z0-9]', '', 'g') IN (SELECT k FROM keys)
            ORDER BY r.received_at DESC LIMIT 200""",
        (client_slug, client_slug, start, end),
    )
    rejects = cur.fetchall()
    for r in rejects:
        r["received_at"] = r["received_at"].isoformat()

    # quality_flags only exist on rows loaded since the flags were added
    cur.execute("SELECT min(check_date) AS d FROM ai_visibility_checks WHERE quality_flags <> '{}'")
    flags_since = cur.fetchone()["d"]

    incomplete = [{"slug": c["slug"], "client": c["client"], "missing": len(c["missing"])}
                  for c in everyone["clients"] if c["missing"]]
    return {
        "week_start": str(start), "week_end": str(end),
        "weeks": [str(w) for w in weeks],
        "has_checks": mine is not None,
        "expected_per_platform": mine["expected_per_platform"] if mine else 0,
        "per_platform": mine["per_platform"] if mine else {p: 0 for p in PLATFORMS},
        "missing": mine["missing"] if mine else [],
        "flagged": flagged,
        "flags_since": str(flags_since) if flags_since else None,
        "rejects": rejects,
        "all_clients": {
            "total": len(everyone["clients"]),
            "complete": len(everyone["clients"]) - len(incomplete),
            "incomplete": incomplete,
            "absent": everyone["absent_clients"],
        },
    }
