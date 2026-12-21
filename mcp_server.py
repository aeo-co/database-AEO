"""
MCP server exposing the Smart Marketer Data Hub to agent clients
(Hermes, Claude Desktop, Claude Code, etc.).

Transport: Streamable HTTP — sits next to Postgres on the VPS, and any
MCP-compatible client (local or remote) can point at the URL. Run with:

    python mcp_server.py            # binds 0.0.0.0:8765 by default
    MCP_HOST=127.0.0.1 MCP_PORT=8765 python mcp_server.py

The tools are read-only primitives over the existing schema. The agent
(reasoning LLM) is responsible for the "does this need improvement?"
verdict — we deliberately do not hard-code thresholds here, per the
"AI visibility data needs to be as it is, no changes" direction.

Resources: none. Tools: seven. All return JSON.
"""
import os
import re
from typing import Any, Optional

from mcp.server.fastmcp import FastMCP

from db import get_conn
from client_context import fetch_client_context, upsert_client_context
from ingest_ai_visibility import slugify, ingest_file as ingest_ai_file
from ingest_shopify_reports import ingest_file as _ingest_csv
import sync_data

# Bind to 0.0.0.0 by default so a VPS deployment is reachable from
# outside the box. Override to 127.0.0.1 for strict local-only use.
HOST = os.getenv("MCP_HOST", "0.0.0.0")
PORT = int(os.getenv("MCP_PORT", "8765"))

mcp = FastMCP(
    "smartmarketer-datahub",
    host=HOST,
    port=PORT,
    json_response=True,
    streamable_http_path="/mcp",
    instructions=(
        "Agency-wide source of truth for client information. When asked "
        "anything about a client, START with get_client_profile(client) — "
        "it returns a compact overview: AI visibility scores, competitors, "
        "latest GA4/GSC totals, Shopify report periods, and the list of "
        "brand docs. Then call ONE focused tool for the detail asked for. "
        "Narrower tools: list_clients (roster), "
        "get_ai_visibility_summary / get_ai_visibility_queries (visibility "
        "numbers and raw AI answers), get_top_mentions (competitor brands), "
        "get_ga4_summary (site traffic), get_gsc_summary (Google organic "
        "search totals), get_gsc_breakdown (one slice: top pages, branded / "
        "non-branded queries, countries, devices, AI-Overview pages), "
        "get_shopify_report (Shopify sections), "
        "get_research_overview / get_research_questions / "
        "get_research_topics / get_research_comments / get_research_sources "
        "(what the audience says and asks on Reddit / YouTube), "
        "get_client_context (one context doc type). Write tools: "
        "ingest_file (.xlsx visibility audit), ingest_shopify_file (.csv "
        "all-data report), ingest_client_context (save brand voice/ICP docs). "
        "Client names resolve flexibly — slug, partial name, or id."
    ),
)


def _resolve_client(cur, query: str) -> Optional[dict]:
    """
    Accept a slug ('altenew', 'outdoorvitals'), a client id (64 or "64"),
    or a name fragment ('outdoor vitals', 'OutdoorVitals'). Tries slug
    first, then id, then falls back to a case-insensitive substring
    match on the client name — so
    "outdoor vitals" or "OutdoorVitals" both find the row whose name is
    "Outdoorvitals" (the README's documented flattened-name case).
    """
    # Some callers (MCP clients) pass the client arg as a dict like
    # {'name': 'Winona'} or {'client': 'Winona'} instead of a string.
    # Unpack the common shapes before coercing, so a dict no longer
    # crashes downstream .strip() calls.
    if isinstance(query, dict):
        for k in ('client', 'name', 'slug', 'client_name', 'value'):
            v = query.get(k)
            if isinstance(v, str) and v.strip():
                query = v
                break
        else:
            query = ' '.join(str(v) for v in query.values() if v)
    if not isinstance(query, str):
        query = str(query)
    query = query.strip()
    slug = slugify(query)
    cur.execute(
        "SELECT id, name, slug FROM clients WHERE slug = %(slug)s;",
        {"slug": slug},
    )
    row = cur.fetchone()
    if row:
        return row
    # A bare number is a client id (e.g. 64 or "64" -> Winona).
    if query.isdigit():
        cur.execute(
            "SELECT id, name, slug FROM clients WHERE id = %(id)s;",
            {"id": int(query)},
        )
        row = cur.fetchone()
        if row:
            return row
    # Fall back: match against the client name OR slug (both stripped
    # of non-alphanumerics so separator differences don't matter). So
    # "outdoor vitals" finds the row whose stored name is "Outdoorvitals"
    # and slug is "outdoorvitals" — the README's documented flattened-
    # name case where the source file had no separator between words.
    needle = re.sub(r"[^a-z0-9]", "", query.strip().lower())
    if not needle:
        return None
    cur.execute(
        "SELECT id, name, slug FROM clients "
        "WHERE regexp_replace(lower(name), '[^a-z0-9]', '', 'g') LIKE %(p1)s "
        "   OR regexp_replace(lower(slug), '[^a-z0-9]', '', 'g') LIKE %(p1)s "
        "LIMIT 1;",
        {"p1": f"%{needle}%"},
    )
    return cur.fetchone()


# shopify_report_sections also stores the GA4 / GSC / meta / AI-snapshot
# parts of each pull. Those have their own tables and tools, and
# gsc_query_concern is internal-only, so Shopify tools exclude them.
_SHOPIFY_SECTION_SQL = "section_name !~ ' (ga4|gsc_|meta$|ai_snapshot)'"


def _num(val):
    if val is None:
        return None
    f = float(val)
    return None if f != f else round(f, 1)


def _mention_name(entry) -> str:
    """`mentions` entries come in two shapes depending on which
    platform's export produced them: a plain string, or a
    {"mention": ..., "position": N} dict."""
    if isinstance(entry, dict):
        return (entry.get("mention") or "").strip()
    return (entry or "").strip()


@mcp.tool()
def list_clients() -> list[dict]:
    """
    List every client in the database (name, slug, id, manager, seo_manager). Call
    this first whenever a question mentions a client by name and you
    need their slug for other tools. Natural questions this answers:
    "which clients do we have?", "who are our clients?", "list clients",
    "who manages client X?". For EVERYTHING about one client in one call
    (visibility scores, Shopify reports, brand contexts, related
    entities), prefer get_client_profile instead.
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, name, slug, manager, seo_manager, created_at FROM clients ORDER BY name;"
            )
            rows = cur.fetchall()
    for r in rows:
        r["created_at"] = r["created_at"].isoformat()
    return rows


@mcp.tool()
def get_client_profile(client: Any) -> dict:
    """
    ONE-CALL complete profile of a single client — the "everything we
    know about client X" tool. Assembles in one response: basic info
    (name, slug, manager), AI visibility summary per platform (scores,
    positions, query counts, date range), top competitor brands
    mentioned alongside them, the latest GA4 and Google Search Console
    totals, Reddit / YouTube research counts, which Shopify report
    periods exist, and the LIST of
    brand-context documents (type, title, size - not their text).
    Use this for: "tell me everything about Winona", "brief me on
    [client]". It is a compact overview: for details call the focused
    tool - get_client_context (a doc's full text), get_ga4_summary,
    get_gsc_summary / get_gsc_breakdown, get_ai_visibility_summary,
    get_research_overview, get_monthly_shopify_report.
    """
    import json as _json

    with get_conn() as conn:
        with conn.cursor() as cur:
            c = _resolve_client(cur, client)
            if not c:
                return {"error": f"no client matching '{client}'"}
            cid = c["id"]

            # --- basic info
            cur.execute(
                "SELECT id, name, slug, manager, seo_manager, created_at FROM clients WHERE id = %s;",
                (cid,))
            basic = cur.fetchone()
            basic["created_at"] = basic["created_at"].isoformat()

            # --- AI visibility summary (per platform)
            cur.execute(
                """
                SELECT platform, count(*) AS queries_tested,
                       avg(visibility_score) AS avg_visibility_score,
                       avg(brand_position) AS avg_brand_position,
                       min(check_date) AS first_check,
                       max(check_date) AS last_check
                FROM ai_visibility_checks WHERE client_id = %s
                GROUP BY platform ORDER BY platform;
                """, (cid,))
            visibility = cur.fetchall()
            for p in visibility:
                p["avg_visibility_score"] = _num(p["avg_visibility_score"])
                p["avg_brand_position"] = _num(p["avg_brand_position"])
                p["first_check"] = p["first_check"].isoformat() if p["first_check"] else None
                p["last_check"] = p["last_check"].isoformat() if p["last_check"] else None

            # --- top mentioned competitor brands
            cur.execute(
                "SELECT mentions FROM ai_visibility_checks WHERE client_id = %s;", (cid,))
            own = c["name"].strip().lower()
            counts: dict[str, int] = {}
            for r in cur.fetchall():
                for m in (r["mentions"] or []):
                    name = _mention_name(m)
                    if not name or own in name.lower():
                        continue
                    counts[name] = counts.get(name, 0) + 1
            top_mentions = [{"name": n, "count": cnt} for n, cnt in
                            sorted(counts.items(), key=lambda kv: kv[1], reverse=True)[:10]]

            # --- latest GA4 / GSC period of each kind (totals only)
            def _latest(table, cols, kind_sql):
                cur.execute(
                    f"""SELECT week_start, week_end, {cols} FROM {table}
                         WHERE client_id = %s AND {kind_sql}
                         ORDER BY week_start DESC, week_end DESC LIMIT 1""", (cid,))
                r = cur.fetchone()
                if r:
                    r["week_start"] = r["week_start"].isoformat()
                    r["week_end"] = r["week_end"].isoformat()
                    for k in list(r):
                        if hasattr(r[k], "as_integer_ratio") and not isinstance(r[k], (int, bool)):
                            r[k] = _num(r[k])  # Decimal -> float; ints stay ints
                return r
            ga4_cols = ("sessions, conversions AS key_events, "
                        "coalesce((metrics->>'invalid')::boolean, false) AS invalid")
            gsc_cols = "clicks, impressions, ctr AS ctr_pct, avg_position"
            traffic = {
                "ga4_latest_month": _latest("ga4_weekly", ga4_cols, "week_end - week_start > 6"),
                "ga4_latest_week": _latest("ga4_weekly", ga4_cols, "week_end - week_start <= 6"),
                "gsc_latest_month": _latest("gsc_weekly", gsc_cols, "week_end - week_start > 6"),
                "gsc_latest_week": _latest("gsc_weekly", gsc_cols, "week_end - week_start <= 6"),
            }

            # --- which Shopify report periods exist (no section data)
            cur.execute(
                f"""SELECT DISTINCT report_period FROM shopify_report_sections
                     WHERE client_id = %s AND {_SHOPIFY_SECTION_SQL}
                     ORDER BY report_period""", (cid,))
            shopify_periods = [r["report_period"] for r in cur.fetchall()]

            # --- audience research: counts only, detail via get_research_* tools
            cur.execute(
                """SELECT (SELECT count(*) FROM research_sources WHERE client_id = %(c)s) AS threads_and_videos,
                          (SELECT count(*) FROM research_comments WHERE client_id = %(c)s) AS comments,
                          (SELECT count(*) FROM research_comment_analysis
                            WHERE client_id = %(c)s AND is_question) AS questions_extracted""",
                {"c": cid})
            research = cur.fetchone()

            # --- brand-context docs: list only, fetch text with get_client_context
            cur.execute(
                """
                SELECT context_type, title, length(content) AS chars, ingested_at
                FROM client_contexts WHERE client_id = %s
                ORDER BY context_type, ingested_at DESC;
                """, (cid,))
            contexts = cur.fetchall()
            for r in contexts:
                r["ingested_at"] = r["ingested_at"].isoformat() if r["ingested_at"] else None

    return {
        "client": basic,
        "ai_visibility": {
            "platforms": visibility,
            "top_competitor_brands": top_mentions,
        },
        "traffic": traffic,
        "shopify_report_periods": shopify_periods,
        "audience_research": research if research["comments"] else None,
        "brand_contexts": {
            "count": len(contexts),
            "docs": contexts,
            "note": "titles only - call get_client_context(client, context_type) for the text",
        },
    }


@mcp.tool()
def get_ai_visibility_summary(client: Any) -> dict:
    """
    Per-platform AI visibility summary for one client: how many queries
    were tested on each platform (chatgpt, perplexity, google_ai_mode),
    the average visibility score (how often the brand appears in AI
    answers), and the average brand position. Natural questions this
    answers: "how visible is X in AI?", "how is X doing on AI
    visibility?", "is X showing up in ChatGPT/Perplexity?". For full
    query-level rows (the actual raw AI answers), use
    get_ai_visibility_queries; for the whole client picture in one call,
    use get_client_profile.
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            c = _resolve_client(cur, client)
            if not c:
                return {"error": f"no client matching '{client}'"}
            cur.execute(
                """
                SELECT
                    v.platform,
                    count(*) AS queries_tested,
                    avg(v.visibility_score) AS avg_visibility_score,
                    avg(v.brand_position)    AS avg_brand_position,
                    min(v.check_date)        AS first_check,
                    max(v.check_date)        AS last_check
                FROM ai_visibility_checks v
                WHERE v.client_id = %(cid)s
                GROUP BY v.platform
                ORDER BY v.platform;
                """,
                {"cid": c["id"]},
            )
            platforms = cur.fetchall()
    for p in platforms:
        p["avg_visibility_score"] = _num(p["avg_visibility_score"])
        p["avg_brand_position"] = _num(p["avg_brand_position"])
        p["first_check"] = p["first_check"].isoformat() if p["first_check"] else None
        p["last_check"] = p["last_check"].isoformat() if p["last_check"] else None
    return {"client": c["name"], "slug": c["slug"], "platforms": platforms}


@mcp.tool()
def get_ai_visibility_queries(
    client: Any,
    platform: Optional[str] = None,
    limit: int = 50,
) -> list[dict]:
    """
    Every AI visibility query row for one client, newest first. Each row
    includes the actual raw AI answer, which brands/URLs it cited, and
    top-brand attributes. Pass `platform` to filter to one ('chatgpt',
    'perplexity', 'google_ai_mode'). Natural questions this answers:
    "what does ChatGPT say when asked about X?", "show me the actual AI
    answers for client X", "which queries does X fail on?", "read me
    X's AI responses". For summary numbers only, use
    get_ai_visibility_summary.
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            c = _resolve_client(cur, client)
            if not c:
                return [{"error": f"no client matching '{client}'"}]
            params = {"cid": c["id"]}
            sql = """
                SELECT
                    v.platform, v.check_date, v.query_text, v.visibility_score,
                    v.brand_position, v.total_brands, v.mentions, v.urls,
                    v.top_brand_attributes, v.raw_output, v.sources,
                    v.related_queries
                FROM ai_visibility_checks v
                WHERE v.client_id = %(cid)s
            """
            if platform:
                sql += " AND v.platform = %(platform)s"
                params["platform"] = platform
            sql += " ORDER BY v.check_date DESC, v.platform LIMIT %(limit)s;"
            cur.execute(sql, {**params, "limit": limit})
            rows = cur.fetchall()
    for r in rows:
        r["check_date"] = r["check_date"].isoformat() if r["check_date"] else None
        r["visibility_score"] = _num(r["visibility_score"])
        r["brand_position"] = _num(r["brand_position"])
        r["total_brands"] = int(r["total_brands"]) if r["total_brands"] is not None else None
        r["mentions"] = [n for m in (r["mentions"] or []) if (n := _mention_name(m))]
    return rows


@mcp.tool()
def get_top_mentions(client: Any, limit: int = 10) -> list[dict]:
    """
    The brands/domains most often mentioned alongside this client in AI
    responses — i.e. who the AI engines name instead of (or next to)
    this client. Filters out the client's own name. Natural questions
    this answers: "who are X's competitors in AI answers?", "which
    brands beat X in ChatGPT?", "what comes up instead of X?".
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            c = _resolve_client(cur, client)
            if not c:
                return [{"error": f"no client matching '{client}'"}]
            cur.execute(
                "SELECT v.mentions FROM ai_visibility_checks v WHERE v.client_id = %(cid)s;",
                {"cid": c["id"]},
            )
            rows = cur.fetchall()
    own = c["name"].strip().lower()
    counts: dict[str, int] = {}
    for r in rows:
        for m in (r["mentions"] or []):
            name = _mention_name(m)
            if not name or own in name.lower():
                continue
            counts[name] = counts.get(name, 0) + 1
    top = sorted(counts.items(), key=lambda kv: kv[1], reverse=True)[:limit]
    return [{"name": n, "count": cnt} for n, cnt in top]


@mcp.tool()
def get_shopify_report(client: Any) -> dict:
    """
    The raw Shopify sections of one client's uploaded reports (sales,
    AI-channel sales, products), each with its own columns and rows:
    "show me X's Shopify numbers". GA4 traffic and Google Search Console
    data are NOT here - use get_ga4_summary, get_gsc_summary and
    get_gsc_breakdown for those.
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            c = _resolve_client(cur, client)
            if not c:
                return {"error": f"no client matching '{client}'"}
            cur.execute(
                """
                SELECT section_name, report_period, columns, rows, source_file, ingested_at
                FROM shopify_report_sections
                WHERE client_id = %(cid)s
                  AND section_name !~ ' (ga4|gsc_|meta$|ai_snapshot)'
                ORDER BY report_period NULLS FIRST, id;
                """,
                {"cid": c["id"]},
            )
            sections = cur.fetchall()
    for s in sections:
        s["ingested_at"] = s["ingested_at"].isoformat() if s["ingested_at"] else None
    return {
        "client": c["name"],
        "slug": c["slug"],
        "section_count": len(sections),
        "sections": sections,
    }


@mcp.tool()
def ingest_file(path: str, passphrase: str = "") -> dict:
    """
    Ingest one AI-visibility .xlsx file (the export from the audit tool)
    into the database — parses the filename for client/platform/date and
    upserts query rows by client+platform+date+query_hash. Same code
    path as the /upload.html dashboard form. Use this when someone says
    "ingest this visibility file", "load the new ChatGPT audit", or
    drops a .xlsx path. Optional passphrase checked if UPLOAD_PASSPHRASE
    is set.
    """
    import os as _os
    expected = _os.getenv("UPLOAD_PASSPHRASE")
    if expected and passphrase != expected:
        return {"status": "error", "reason": "wrong passphrase"}
    from pathlib import Path as _P
    p = _P(path)
    if not p.exists():
        return {"filename": p.name, "status": "error", "reason": f"file not found: {path}"}
    return ingest_ai_file(p)


@mcp.tool()
def ingest_shopify_file(path: str, passphrase: str = "") -> dict:
    """
    Ingest one Shopify/web report .csv (named {client}-all-data.csv) —
    parses '=== Section ===' blocks (GSC, sales, weekly AEO summaries)
    and stores each section generically. Same code path as the
    dashboard upload. Use this when someone says "ingest the Shopify
    report", "load this all-data CSV", or drops a
    {client}-all-data.csv path. Optional passphrase checked if
    UPLOAD_PASSPHRASE is set.
    """
    import os as _os
    expected = _os.getenv("UPLOAD_PASSPHRASE")
    if expected and passphrase != expected:
        return {"status": "error", "reason": "wrong passphrase"}
    from pathlib import Path as _P
    p = _P(path)
    if not p.exists():
        return {"filename": p.name, "status": "error", "reason": f"file not found: {path}"}
    return _ingest_csv(p)


@mcp.tool()
def get_client_context(client: Any, context_type: str) -> dict:
    """
    Fetch whole brand-context documents for one client by context_type:
    'brand_voice' (how the client writes/speaks), 'icp' (ideal customer
    profile — who they target), 'journey_map', 'case_study', etc.
    Returns the full markdown text of each matching doc. Natural
    questions this answers: "what's Nike's brand voice?", "who is X's
    target customer?", "what's X's ICP?", "give me X's brand guidelines
    so I can write a post". To see every context doc at once (plus
    everything else about the client), use get_client_profile. To find
    docs by meaning rather than type, no tool needed — the whole doc is
    returned here.
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            c = _resolve_client(cur, client)
            if not c:
                return {"error": f"no client matching '{client}'"}
    rows = fetch_client_context(c["id"], context_type)
    return {
        "client": c["name"],
        "slug": c["slug"],
        "context_type": context_type,
        "count": len(rows),
        "contexts": rows,
    }


@mcp.tool()
def ingest_client_context(
    client: Any,
    context_type: str,
    content: str,
    title: str = "",
    metadata: Optional[dict] = None,
    passphrase: str = "",
) -> dict:
    """
    Store or update one brand-context document for a client and embed
    it for similarity search. `content` is the WHOLE markdown doc (not
    fragmented); context_type is 'brand_voice' | 'icp' | 'journey_map' |
    'case_study' | ...; upserts on (client, context_type, title) so
    re-ingesting replaces the previous version. Embedding is LOCAL
    (all-MiniLM-L6-v2) — no API key. Use this when someone says "save
    this as X's brand voice", "update X's ICP", "add this case study
    for X". After ingesting new ICP docs, run refresh_similar_clients
    to update the similarity graph. Optional passphrase checked if
    UPLOAD_PASSPHRASE is set (same gate as the other write tools).
    """
    import os as _os
    expected = _os.getenv("UPLOAD_PASSPHRASE")
    if expected and passphrase != expected:
        return {"status": "error", "reason": "wrong passphrase"}
    with get_conn() as conn:
        with conn.cursor() as cur:
            c = _resolve_client(cur, client)
            if not c:
                return {"status": "error", "reason": f"no client matching '{client}'"}
    try:
        result = upsert_client_context(
            client_id=c["id"],
            context_type=context_type,
            content=content,
            title=title or None,
            metadata=metadata or {},
        )
    except Exception as e:
        return {"status": "error", "reason": str(e)}
    return {
        "status": "ok",
        "inserted" if result["inserted"] else "replaced": True,
        "id": result["id"],
        "client": c["name"],
        "context_type": context_type,
        "title": result["title"],
    }


# ---------------------------------------------------------------- live analytics
# The n8n analytics sync writes GA4 and Search Console data every day
# (ga4_by_source, ga4_by_channel_page, gsc_totals, gsc_by_query_page). These
# tools read it through sync_data - the same code as the dashboard's Live views.

_KIND_ALIASES = {"day": "day", "daily": "day", "week": "week", "weekly": "week",
                 "month": "month", "monthly": "month"}


def _live_kind(kind: str) -> str:
    k = _KIND_ALIASES.get((kind or "month").strip().lower())
    if not k:
        raise ValueError("kind must be 'day', 'week' or 'month'")
    return k


def _live_period(period: str, kind: str) -> str:
    """'latest', a month '2026-11', an ISO week '2026-W47' or any date ->
    'latest' or the start date of the period of that kind containing it."""
    from datetime import date as _d, timedelta as _td
    per = (period or "latest").strip()
    if per.lower() in ("latest", "last", "current", ""):
        return "latest"
    if re.fullmatch(r"\d{4}-\d{2}", per):
        d = _d.fromisoformat(per + "-01")
        if kind != "month":
            raise ValueError("a month like '2026-11' needs kind='month'")
    elif re.fullmatch(r"\d{4}-?W\d{1,2}", per, re.I):
        y, w = re.split(r"-?W", per.upper())
        d = _d.fromisocalendar(int(y), int(w), 1)
        if kind != "week":
            raise ValueError("an ISO week like '2026-W47' needs kind='week'")
    else:
        d = _d.fromisoformat(per[:10])
    if kind == "month":
        d = d.replace(day=1)
    elif kind == "week":
        d = d - _td(days=d.weekday())
    return d.isoformat()


def _live_call(fn, client, kind, *args, history_tool=""):
    with get_conn() as conn, conn.cursor() as cur:
        cli = _resolve_client(cur, client)
    if not cli:
        return {"error": f"no client matching '{client}'",
                "hint": "call list_clients for valid slugs"}
    try:
        out = fn(cli["slug"], kind, *args)
    except ValueError as e:
        return {"error": str(e)}
    if not out.get("periods", out.get("rows")):
        out["note"] = (out.get("note") or "no synced data for this client and period")
        if history_tool:
            out["note"] += (f" - the daily sync may not cover this client yet; "
                            f"{history_tool} has the older uploaded reports")
    return out


GA4_LIVE_BREAKDOWNS = {
    "channel": "sessions by default channel group (Organic Search, Direct, Referral, ...)",
    "page": "top landing pages",
    "source": "top session sources (google, chatgpt.com, ...)",
}


@mcp.tool()
def get_ga4_live(client: Any, kind: str = "month", limit: int = 0,
                 breakdown: str = "", period: str = "latest") -> dict:
    """
    CURRENT Google Analytics 4 data for one client from the daily sync
    (updated every morning, normally through yesterday). Prefer this over
    get_ga4_summary for anything recent: "how did Outdoor Vitals' traffic
    do this month?", "sessions per week since November", "how much traffic
    came from ChatGPT yesterday?", "top landing pages last week".

    Without breakdown: totals per period, oldest first - sessions, engaged
    sessions, key events, revenue, AI-assistant sessions and ai_by_engine
    (ChatGPT, Gemini, Perplexity, Claude, Copilot, ...).
    kind - 'day', 'week' (Mon-Sun) or 'month'. limit - how many periods
    (default 60 days / 26 weeks / 16 months).

    With breakdown ('channel', 'page' or 'source'): the top rows for ONE
    period - period is 'latest' (default), a month '2026-11', an ISO week
    '2026-W47' or any date (the period of `kind` containing it).

    partial=true means the period hasn't ended or Google's numbers haven't
    settled yet: say "so far" and don't compare it with full periods as if
    final. Weeks and months were pulled from Google as whole ranges, so
    never add days up into a week or weeks into a month (users don't add up).
    Data starts when the client was added to the sync (Nov 2026 for most).
    Clients not in the sync return a note - use get_ga4_summary for their
    older uploaded reports.
    """
    try:
        k = _live_kind(kind)
        bd = (breakdown or "").strip().lower()
        if bd:
            if bd not in GA4_LIVE_BREAKDOWNS:
                return {"error": f"unknown breakdown '{breakdown}'", "valid": GA4_LIVE_BREAKDOWNS}
            per = _live_period(period, k)
            return _live_call(sync_data.ga4_breakdown, client, k, per, bd, int(limit) or 25,
                              history_tool="get_ga4_summary")
    except ValueError as e:
        return {"error": str(e)}
    return _live_call(sync_data.ga4_periods, client, k, int(limit) or None,
                      history_tool="get_ga4_summary")


GSC_LIVE_BREAKDOWNS = {
    "query": "top search queries",
    "page": "top landing pages",
    "country": "top countries",
    "device": "mobile / desktop / tablet split",
}


@mcp.tool()
def get_gsc_live(client: Any, kind: str = "month", limit: int = 0,
                 breakdown: str = "", period: str = "latest") -> dict:
    """
    CURRENT Google Search Console (organic web search) data for one client
    from the daily sync (Google's data lags 2-3 days). Prefer this over
    get_gsc_summary for anything recent: "how are Jamie Anne's Google clicks
    this month?", "impressions per week since November", "top queries last
    week for Bonjil", "which pages got the most clicks in November?".

    Without breakdown: site totals per period, oldest first - clicks,
    impressions, CTR %, average position. kind - 'day', 'week' (Mon-Sun) or
    'month'. limit - how many periods (default 60 days / 26 weeks / 16 months).

    With breakdown ('query', 'page', 'country' or 'device'): the top rows
    for ONE period - period is 'latest' (default), a month '2026-11', an ISO
    week '2026-W47' or any date. Google hides anonymised queries, so query
    and page rows add up to less than the totals - coverage_note says how much.

    partial=true means the period isn't over or not settled yet: say "so far".
    Never add days into weeks or weeks into months. This has no branded /
    non-branded split or AI Overview counts - those exist only in the older
    uploaded reports (get_gsc_summary / get_gsc_breakdown). Clients not in
    the sync return a note.
    """
    try:
        k = _live_kind(kind)
        bd = (breakdown or "").strip().lower()
        if bd:
            if bd not in GSC_LIVE_BREAKDOWNS:
                return {"error": f"unknown breakdown '{breakdown}'", "valid": GSC_LIVE_BREAKDOWNS}
            per = _live_period(period, k)
            return _live_call(sync_data.gsc_breakdown, client, k, per, bd, int(limit) or 25,
                              history_tool="get_gsc_summary")
    except ValueError as e:
        return {"error": str(e)}
    return _live_call(sync_data.gsc_periods, client, k, int(limit) or None,
                      history_tool="get_gsc_summary")


def _newer_sync(cur, cid: int, table: str, extra: str = "") -> Optional[str]:
    """Latest day the daily sync has for this client, if any."""
    cur.execute(f"""SELECT max(period_start) AS d FROM {table}
                     WHERE client_id = %s AND period_kind = 'day' {extra}""", (cid,))
    d = cur.fetchone()["d"]
    return d.isoformat() if d else None


@mcp.tool()
def get_ga4_summary(client: Any, limit: int = 12) -> dict:
    """
    HISTORICAL GA4 reports (uploaded weekly/monthly reports, up to late
    Nov 2026). For recent or daily numbers use get_ga4_live; when the sync
    has newer data this returns live_data_through.
    GA4 (Google Analytics 4) traffic summary for one client: sessions,
    engaged sessions, engagement rate, key events, and AI-referral
    breakdown (chatgpt.com, gemini, claude.ai, perplexity, etc.) for
    each ingested period (weekly or monthly), oldest first. Each period
    has period_kind 'weekly' or 'monthly'; months and weeks overlap, so
    totals are given per kind - never add the two together.
    Periods with invalid=true are known-bad tracking (e.g. The Swell Score
    before June 2026): they are left out of totals and must not be quoted
    as real numbers. not_reported lists metrics withheld on purpose (e.g.
    Winona revenue) - don't estimate them. caveats are the source notes.
    Answers
    natural questions like "how is Winona's traffic trending?",
    "how many sessions did Outdoor Vitals get in September?", "how
    much traffic comes from ChatGPT?", "GA4 data for Guidepost".
    Use list_clients first if unsure of the slug. 'client' accepts
    slug or name (case-insensitive).
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, name, slug FROM clients WHERE slug ILIKE %s OR name ILIKE %s",
                (client, client),
            )
            cli = cur.fetchone()
            if not cli:
                return {"error": f"no client matching '{client}'",
                        "hint": "call list_clients for valid slugs"}
            cur.execute(
                """SELECT week_start, week_end, sessions, conversions, metrics
                   FROM ga4_weekly WHERE client_id=%s
                   ORDER BY week_start DESC, week_end DESC LIMIT %s""",
                (cli["id"], max(1, min(limit, 52))),
            )
            rows = cur.fetchall()
            live = _newer_sync(cur, cli["id"], "ga4_by_source")
    live_hint = ({"live_data_through": live,
                  "live_hint": "the daily sync has newer GA4 data - call get_ga4_live"}
                 if live else {})
    if not rows:
        return {"client": cli["name"], "slug": cli["slug"],
                "periods": [],
                "note": "no GA4 data ingested yet for this client", **live_hint}
    periods = []
    for r in reversed(rows):  # chronological order for trends
        m = r["metrics"] or {}
        days = (r["week_end"] - r["week_start"]).days + 1
        periods.append({
            "period_start": r["week_start"].isoformat(),
            "period_end": r["week_end"].isoformat(),
            "period_kind": "weekly" if days <= 7 else "monthly",
            "invalid": bool(m.get("invalid")),
            "sessions": r["sessions"],
            "key_events": r["conversions"],
            "engaged_sessions": m.get("engaged_sessions"),
            "revenue_usd": m.get("revenue_usd"),
            "ai_referrals_total": m.get("ai_total"),
            "ai_by_source": m.get("ai_by_source"),
            "direct": m.get("direct"),
            "youtube": m.get("youtube"),
            "not_reported": m.get("not_reported"),
            "caveats": m.get("caveats"),
        })
    # Months and weeks overlap (Oct 2026 contains 2026-10-wk1), so summing
    # every period would double count - total each kind separately.
    # Invalid periods are excluded.
    totals = {}
    for kind in ("monthly", "weekly"):
        ps = [p for p in periods if p["period_kind"] == kind and not p["invalid"]]
        if ps:
            totals[kind] = {"periods": len(ps),
                            "sessions": sum(p["sessions"] or 0 for p in ps),
                            "key_events": sum(p["key_events"] or 0 for p in ps)}
        skipped = sum(1 for p in periods if p["period_kind"] == kind and p["invalid"])
        if skipped:
            totals.setdefault(kind, {})["invalid_periods_excluded"] = skipped
    return {"client": cli["name"], "slug": cli["slug"],
            "periods_returned": len(periods),
            "range": [min(p["period_start"] for p in periods),
                      max(p["period_end"] for p in periods)],
            "totals": totals,
            **live_hint,
            "periods": periods}


@mcp.tool()
def get_gsc_summary(client: Any, limit: int = 12, period_kind: str = "",
                    include_internal: bool = False) -> dict:
    """
    HISTORICAL Search Console reports (uploaded, up to late Nov 2026) -
    the only source for the branded split and AI Overview counts. For recent
    clicks / impressions use get_gsc_live; when the sync has newer data this
    returns live_data_through.
    Google Search Console (organic search) summary for one client: clicks,
    impressions, CTR %, average position, branded vs non-branded query
    split, and Google AI-features (AI Overviews / AI Mode) impressions,
    per ingested period, oldest first. Answers "how is Winona's organic
    search trending?", "how many clicks did Rootganic get from Google in
    October?", "how much of Outdoor Vitals' search traffic is branded?",
    "how many AI Overview impressions does Jamie Anne get?".

    Each period has period_kind 'weekly' or 'monthly'. Months and weeks
    overlap, so totals are given per kind - never add the two together.
    period_kind='weekly' or 'monthly' returns only that kind.

    For top pages, queries, countries, devices or AI-features pages use
    get_gsc_breakdown instead - this tool returns totals only.

    include_internal=True adds branded *concern* query totals (e.g.
    "<brand> scam", "cancel <brand>"). INTERNAL ONLY - never put them in
    anything client-facing without Julian's sign-off. Leave it False
    unless the user explicitly asks for concern queries.

    'client' accepts a slug, id, or name fragment. Clients whose GSC
    access is still pending have no rows yet.
    """
    kind = (period_kind or "").strip().lower()
    if kind not in ("", "weekly", "monthly"):
        return {"error": f"period_kind must be 'weekly', 'monthly' or empty, got '{period_kind}'"}
    with get_conn() as conn:
        with conn.cursor() as cur:
            cli = _resolve_client(cur, client)
            if not cli:
                return {"error": f"no client matching '{client}'",
                        "hint": "call list_clients for valid slugs"}
            kind_sql = ""
            if kind == "weekly":
                kind_sql = "AND week_end - week_start <= 6"
            elif kind == "monthly":
                kind_sql = "AND week_end - week_start > 6"
            cur.execute(
                f"""SELECT week_start, week_end, clicks, impressions, ctr, avg_position, metrics
                      FROM gsc_weekly WHERE client_id = %s {kind_sql}
                     ORDER BY week_start DESC, week_end DESC LIMIT %s""",
                (cli["id"], max(1, min(int(limit), 52))),
            )
            rows = cur.fetchall()
            live = _newer_sync(cur, cli["id"], "gsc_totals", "AND search_type = 'web'")
    live_hint = ({"live_data_through": live,
                  "live_hint": "the daily sync has newer Search Console data - call get_gsc_live"}
                 if live else {})
    if not rows:
        return {"client": cli["name"], "slug": cli["slug"], "periods": [],
                "note": "no GSC data ingested for this client (GSC access may still be pending)",
                **live_hint}

    periods = []
    for r in reversed(rows):  # chronological
        m = r["metrics"] or {}
        web = m.get("web") or {}
        ai = ((m.get("ai_features") or {}).get("rows") or {}).get("total") or {}
        days = (r["week_end"] - r["week_start"]).days + 1
        p = {
            "period_start": r["week_start"].isoformat(),
            "period_end": r["week_end"].isoformat(),
            "period_kind": "weekly" if days <= 7 else "monthly",
            "clicks": r["clicks"],
            "impressions": r["impressions"],
            "ctr_pct": _num(r["ctr"]),
            "avg_position": _num(r["avg_position"]),
            "branded": {k: v for k, v in (web.get("branded_queries") or {}).items() if k != "caveat"} or None,
            "nonbranded": {k: v for k, v in (web.get("nonbranded_queries") or {}).items() if k != "caveat"} or None,
            "clicks_anonymized_or_beyond_export":
                (web.get("anonymized_or_beyond_export") or {}).get("clicks"),
            "ai_features": {
                "impressions": ai.get("impressions"),
                "pages_with_impressions": ai.get("page_count"),
                "window": (m.get("ai_features") or {}).get("window"),
            } if ai else None,
            "notes": sorted(set(
                (m.get("total_caveats") or [])
                + ([web["branded_queries"]["caveat"]] if (web.get("branded_queries") or {}).get("caveat") else [])
                + ((m.get("ai_features") or {}).get("caveats") or [])
            )) or None,
        }
        if include_internal and m.get("internal_only"):
            io = m["internal_only"]
            p["internal_only"] = {
                "WARNING": "INTERNAL ONLY - never client-facing without Julian",
                "branded_concern_totals": (io.get("web") or {}).get("branded_concern_queries"),
                "concern_queries": "use get_gsc_breakdown(kind='query_concern', include_internal=True)",
            }
        periods.append(p)

    totals = {}
    for k in ("monthly", "weekly"):
        ps = [p for p in periods if p["period_kind"] == k]
        if ps:
            totals[k] = {"periods": len(ps),
                         "clicks": sum(p["clicks"] or 0 for p in ps),
                         "impressions": sum(p["impressions"] or 0 for p in ps)}
    return {"client": cli["name"], "slug": cli["slug"],
            "periods_returned": len(periods),
            "range": [min(p["period_start"] for p in periods),
                      max(p["period_end"] for p in periods)],
            "totals": totals,
            **live_hint,
            "periods": periods}



GSC_BREAKDOWN_KINDS = {
    "query_branded": "top branded search queries (brand name in the query)",
    "query_nonbranded": "top non-branded search queries",
    "page": "top landing pages",
    "country": "top countries",
    "device": "mobile / desktop / tablet split",
    "search_appearance": "search result features (rich results, translated results, ...)",
    "ai_features_page": "pages getting Google AI Overviews / AI Mode impressions",
    "ai_features_country": "AI-features impressions by country",
    "ai_features_device": "AI-features impressions by device",
    "query_concern": "INTERNAL ONLY branded concern queries (needs include_internal=True)",
}


@mcp.tool()
def get_gsc_breakdown(client: Any, kind: str, period: str = "latest",
                      period_kind: str = "monthly", limit: int = 20,
                      include_internal: bool = False) -> dict:
    """
    HISTORICAL (uploaded reports, up to late Nov 2026). For recent top
    queries / pages / countries / devices use get_gsc_live(breakdown=...);
    use this one for branded vs non-branded, search appearance, AI-features
    and concern queries, which only the uploaded reports have.
    ONE specific Google Search Console breakdown for one client and one
    period - use this instead of pulling everything when the user asks
    for a specific slice: "top pages for Winona last month", "Outdoor
    Vitals' top non-branded queries this week", "which countries does
    Rootganic get search clicks from", "mobile vs desktop for Jamie Anne",
    "which Winona pages show up in AI Overviews".

    kind (required) - one of:
      query_branded, query_nonbranded, page, country, device,
      search_appearance, ai_features_page, ai_features_country,
      ai_features_device, query_concern.
    period - 'latest' (default), a month '2026-10', an ISO week '2026-W42',
      or any date '2026-10-14' (the period of period_kind containing it).
    period_kind - 'monthly' (default) or 'weekly'.
    limit - max rows (default 20). Rows are sorted by clicks (impressions
      for ai_features_*). The pulls only keep the top 5-20 items per
      breakdown, so this is a top-N list, not every page/query.

    query_concern rows (e.g. "<brand> scam", "cancel <brand>") are INTERNAL
    ONLY and returned only with include_internal=True - never put them in
    anything client-facing without Julian's sign-off.
    """
    from datetime import date as _d
    kind = (kind or "").strip().lower()
    if kind not in GSC_BREAKDOWN_KINDS:
        return {"error": f"unknown kind '{kind}'", "valid_kinds": GSC_BREAKDOWN_KINDS}
    if kind == "query_concern" and not include_internal:
        return {"error": "query_concern is INTERNAL ONLY - pass include_internal=True "
                         "only if the user explicitly asked for concern queries"}
    pk = (period_kind or "monthly").strip().lower()
    if pk not in ("monthly", "weekly"):
        return {"error": "period_kind must be 'monthly' or 'weekly'"}
    kind_sql = "week_end - week_start > 6" if pk == "monthly" else "week_end - week_start <= 6"

    per = (period or "latest").strip()
    target = None
    try:
        if per.lower() == "latest":
            target = None
        elif re.fullmatch(r"\d{4}-\d{2}", per):
            if pk == "weekly":
                return {"error": "a month like '2026-10' needs period_kind='monthly'"}
            target = _d.fromisoformat(per + "-01")
        elif re.fullmatch(r"\d{4}-?W\d{1,2}", per, re.I):
            y, w = re.split(r"-?W", per.upper())
            target = _d.fromisocalendar(int(y), int(w), 1)
        else:
            target = _d.fromisoformat(per[:10])
    except ValueError:
        return {"error": f"can't read period '{period}'",
                "hint": "use 'latest', '2026-10', '2026-W42' or '2026-10-14'"}

    with get_conn() as conn:
        with conn.cursor() as cur:
            cli = _resolve_client(cur, client)
            if not cli:
                return {"error": f"no client matching '{client}'",
                        "hint": "call list_clients for valid slugs"}
            if target is None:
                cur.execute(
                    f"""SELECT week_start, week_end FROM gsc_weekly
                         WHERE client_id = %s AND {kind_sql}
                         ORDER BY week_start DESC, week_end DESC LIMIT 1""", (cli["id"],))
            else:
                cur.execute(
                    f"""SELECT week_start, week_end FROM gsc_weekly
                         WHERE client_id = %s AND {kind_sql}
                           AND week_start <= %s AND week_end >= %s
                         ORDER BY week_end - week_start, week_start DESC LIMIT 1""",
                    (cli["id"], target, target))
            per_row = cur.fetchone()
            if not per_row:
                cur.execute(
                    f"""SELECT week_start, week_end FROM gsc_weekly
                         WHERE client_id = %s AND {kind_sql}
                         ORDER BY week_start DESC LIMIT 12""", (cli["id"],))
                avail = [f"{r['week_start']}..{r['week_end']}" for r in cur.fetchall()]
                return {"client": cli["name"], "slug": cli["slug"], "kind": kind, "rows": [],
                        "note": f"no {pk} GSC period matching '{period}'",
                        "available_periods": avail or "none (GSC access may be pending)"}
            order = ("impressions DESC NULLS LAST" if kind.startswith("ai_features")
                     else "clicks DESC NULLS LAST, impressions DESC NULLS LAST")
            cur.execute(
                f"""SELECT item, clicks, impressions, ctr_pct, avg_position, note
                      FROM gsc_breakdowns
                     WHERE client_id = %s AND week_start = %s AND week_end = %s AND kind = %s
                       AND (internal_only = false OR %s)
                     ORDER BY {order} LIMIT %s""",
                (cli["id"], per_row["week_start"], per_row["week_end"], kind,
                 include_internal, max(1, min(int(limit), 100))))
            rows = cur.fetchall()
    notes = sorted({r.pop("note") for r in rows if r.get("note")})
    for r in rows:
        r.pop("note", None)
        r["ctr_pct"] = _num(r["ctr_pct"])
        r["avg_position"] = _num(r["avg_position"])
        if kind.startswith("ai_features"):
            r.pop("clicks"); r.pop("ctr_pct"); r.pop("avg_position")
    out = {"client": cli["name"], "slug": cli["slug"], "kind": kind,
           "description": GSC_BREAKDOWN_KINDS[kind],
           "period_start": per_row["week_start"].isoformat(),
           "period_end": per_row["week_end"].isoformat(),
           "period_kind": pk, "rows": rows, "notes": notes or None}
    if kind == "query_concern":
        out["WARNING"] = "INTERNAL ONLY - never client-facing without Julian"
    return out


def _period_bounds(period: str):
    """
    Parse a period string into (start_date, end_date, label, kind).
    Accepts:
      - ISO week: '2026-W42' or '2026W42'
      - Week-start date: '2026-10-19'
      - Month: '2026-10'
      - 'latest' / 'last' / 'current' -> most recent period with data
    Returns ('__latest__', None, 'latest', None) for latest,
    (None, None, None, None) when it cannot parse.
    """
    from datetime import date, timedelta
    period = (period or "").strip()
    if period.lower() in ("", "latest", "last", "current", "now"):
        return "__latest__", None, "latest", None
    m = re.fullmatch(r"(\d{4})-?W(\d{1,2})", period, re.IGNORECASE)
    if m:
        # ISO week -> Monday of that week
        year, wk = int(m.group(1)), int(m.group(2))
        d = date(year, 1, 4)  # ISO week 1 always contains Jan 4
        d = d + timedelta(days=(wk - 1) * 7 - d.isoweekday() + 1)
        return d, d + timedelta(days=6), f"{year}-W{wk:02d}", "week"
    m = re.fullmatch(r"(\d{4})-(\d{2})", period)
    if m:
        year, mo = int(m.group(1)), int(m.group(2))
        if 1 <= mo <= 12:
            nxt = date(year + (1 if mo == 12 else 0), 1 if mo == 12 else mo + 1, 1)
            return date(year, mo, 1), nxt - timedelta(days=1), f"{year}-{mo:02d}", "month"
    m = re.fullmatch(r"(\d{4})-(\d{2})-(\d{2})", period)
    if m:
        d = date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
        d = d - timedelta(days=d.isoweekday() - 1)  # snap to that week's Monday
        return d, d + timedelta(days=6), d.isoformat(), "week"
    return None, None, None, None


@mcp.tool()
def get_weekly_ai_visibility_report(client: Any, week: str = "latest") -> dict:
    """
    FULL weekly AI-visibility report for one client, built for Slack agents:
    per-platform averages (visibility score, brand position, mention rate),
    query counts, week-over-week delta vs the previous week, and the best
    and weakest individual queries of the week. 'week' accepts an ISO week
    label ('2026-W42'), a week-start date ('2026-10-19'), or 'latest'
    (default = most recent week with data). Natural questions: "give me
    Winona's weekly AI visibility report", "how did Outdoor Vitals do in
    AI visibility last week?".
    """
    from datetime import timedelta
    with get_conn() as conn:
        with conn.cursor() as cur:
            c = _resolve_client(cur, client)
            if not c:
                return {"error": f"no client matching '{client}'",
                        "hint": "call list_clients for valid slugs"}
            if week.lower() in ("latest", "last", "current", "now", ""):
                cur.execute(
                    "SELECT max(check_date) AS latest FROM ai_visibility_checks WHERE client_id=%(cid)s",
                    {"cid": c["id"]})
                latest = cur.fetchone()["latest"]
                if not latest:
                    return {"client": c["name"], "slug": c["slug"],
                            "note": "no AI visibility data ingested yet for this client"}
                start = latest - timedelta(days=latest.isoweekday() - 1)
                label = start.isoformat()
            else:
                start, end, label, kind = _period_bounds(week)
                if start is None or start == "__latest__" or kind != "week":
                    return {"error": f"could not parse week '{week}'",
                            "hint": "use '2026-W42', '2026-10-19', or 'latest'"}
            end = start + timedelta(days=6)
            prev_start, prev_end = start - timedelta(days=7), start - timedelta(days=1)

            def _platform_rows(w_start, w_end):
                cur.execute(
                    """
                    SELECT platform, count(*) AS queries_tested,
                           avg(visibility_score) AS avg_visibility_score,
                           avg(brand_position) AS avg_brand_position,
                           sum(CASE WHEN visibility_score > 0 THEN 1 ELSE 0 END) AS mentions_found,
                           min(check_date) AS first_check, max(check_date) AS last_check
                    FROM ai_visibility_checks
                    WHERE client_id = %(cid)s AND check_date BETWEEN %(s)s AND %(e)s
                    GROUP BY platform ORDER BY platform
                    """,
                    {"cid": c["id"], "s": w_start, "e": w_end})
                rows = cur.fetchall()
                for r in rows:
                    r["avg_visibility_score"] = _num(r["avg_visibility_score"])
                    r["avg_brand_position"] = _num(r["avg_brand_position"])
                    r["mention_rate_pct"] = _num(100.0 * r["mentions_found"] / r["queries_tested"]) if r["queries_tested"] else None
                    r["first_check"] = r["first_check"].isoformat()
                    r["last_check"] = r["last_check"].isoformat()
                return rows

            platforms = _platform_rows(start, end)
            prev_platforms = _platform_rows(prev_start, prev_end)
            prev_by_plat = {r["platform"]: r for r in prev_platforms}
            for r in platforms:
                prev = prev_by_plat.get(r["platform"])
                if prev and prev["avg_visibility_score"] is not None and r["avg_visibility_score"] is not None:
                    r["prev_week_avg_visibility"] = prev["avg_visibility_score"]
                    r["wow_delta"] = _num(r["avg_visibility_score"] - prev["avg_visibility_score"])

            cur.execute(
                """
                SELECT platform, check_date, query_text, visibility_score, brand_position, total_brands
                FROM ai_visibility_checks
                WHERE client_id = %(cid)s AND check_date BETWEEN %(s)s AND %(e)s
                  AND total_brands > 0
                ORDER BY visibility_score DESC LIMIT 5
                """, {"cid": c["id"], "s": start, "e": end})
            best = cur.fetchall()
            cur.execute(
                """
                SELECT platform, check_date, query_text, visibility_score, brand_position, total_brands
                FROM ai_visibility_checks
                WHERE client_id = %(cid)s AND check_date BETWEEN %(s)s AND %(e)s
                  AND total_brands > 0
                ORDER BY visibility_score ASC LIMIT 5
                """, {"cid": c["id"], "s": start, "e": end})
            worst = cur.fetchall()
            for lst in (best, worst):
                for r in lst:
                    r["check_date"] = r["check_date"].isoformat()
                    r["visibility_score"] = _num(r["visibility_score"])
                    r["brand_position"] = _num(r["brand_position"])
                    r["query_text"] = (r["query_text"] or "")[:200]

    return {
        "client": c["name"], "slug": c["slug"],
        "week": label, "week_start": start.isoformat(), "week_end": end.isoformat(),
        "platforms": platforms,
        "total_queries": sum(r["queries_tested"] for r in platforms),
        "top_queries": best[:5],
        "weakest_queries": worst[:5],
    }


@mcp.tool()
def get_monthly_ai_visibility_report(client: Any, month: str = "latest") -> dict:
    """
    FULL monthly AI-visibility report for one client: per-platform monthly
    averages (visibility score, brand position, mention rate), query volume,
    month-over-month delta vs the previous month, and the week-by-week
    trajectory inside the month. 'month' accepts '2026-10' style or
    'latest' (default = most recent month with data). Natural questions:
    "give me BONJIL's monthly AI visibility report", "how did UV Skinz
    trend in AI visibility in September?".
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            c = _resolve_client(cur, client)
            if not c:
                return {"error": f"no client matching '{client}'",
                        "hint": "call list_clients for valid slugs"}
            cur.execute(
                "SELECT to_char(max(check_date), 'YYYY-MM') AS latest FROM ai_visibility_checks WHERE client_id=%(cid)s",
                {"cid": c["id"]})
            latest = cur.fetchone()["latest"]
            if not latest:
                return {"client": c["name"], "slug": c["slug"],
                        "note": "no AI visibility data ingested yet for this client"}
            month = (month or "").strip()
            if month.lower() in ("latest", "last", "current", "now", ""):
                mlabel = latest
            elif re.fullmatch(r"\d{4}-\d{2}", month):
                mlabel = month
            else:
                return {"error": f"could not parse month '{month}'",
                        "hint": "use '2026-10' style or 'latest'"}
            prev_label = None
            if mlabel != latest:
                y, mo = int(mlabel[:4]), int(mlabel[5:7])
                prev_label = f"{y - 1 if mo == 1 else y}-{12 if mo == 1 else mo - 1:02d}"

            def _month_rows(label):
                cur.execute(
                    """
                    SELECT platform, count(*) AS queries_tested,
                           avg(visibility_score) AS avg_visibility_score,
                           avg(brand_position) AS avg_brand_position,
                           sum(CASE WHEN visibility_score > 0 THEN 1 ELSE 0 END) AS mentions_found,
                           min(check_date) AS first_check, max(check_date) AS last_check
                    FROM ai_visibility_checks
                    WHERE client_id = %(cid)s AND to_char(check_date, 'YYYY-MM') = %(m)s
                    GROUP BY platform ORDER BY platform
                    """, {"cid": c["id"], "m": label})
                rows = cur.fetchall()
                for r in rows:
                    r["avg_visibility_score"] = _num(r["avg_visibility_score"])
                    r["avg_brand_position"] = _num(r["avg_brand_position"])
                    r["mention_rate_pct"] = _num(100.0 * r["mentions_found"] / r["queries_tested"]) if r["queries_tested"] else None
                    r["first_check"] = r["first_check"].isoformat()
                    r["last_check"] = r["last_check"].isoformat()
                return rows

            platforms = _month_rows(mlabel)
            prev_platforms = _month_rows(prev_label) if prev_label else []
            prev_by_plat = {r["platform"]: r for r in prev_platforms}
            for r in platforms:
                prev = prev_by_plat.get(r["platform"])
                if prev and prev["avg_visibility_score"] is not None and r["avg_visibility_score"] is not None:
                    r["prev_month_avg_visibility"] = prev["avg_visibility_score"]
                    r["mom_delta"] = _num(r["avg_visibility_score"] - prev["avg_visibility_score"])

            cur.execute(
                """
                SELECT date_trunc('week', check_date)::date AS week_start,
                       platform, count(*) AS queries,
                       avg(visibility_score) AS avg_visibility_score
                FROM ai_visibility_checks
                WHERE client_id = %(cid)s AND to_char(check_date, 'YYYY-MM') = %(m)s
                GROUP BY 1, 2 ORDER BY 1, 2
                """, {"cid": c["id"], "m": mlabel})
            weeks = cur.fetchall()
            for r in weeks:
                r["week_start"] = r["week_start"].isoformat()
                r["avg_visibility_score"] = _num(r["avg_visibility_score"])

    return {
        "client": c["name"], "slug": c["slug"], "month": mlabel,
        "platforms": platforms,
        "total_queries": sum(r["queries_tested"] for r in platforms),
        "weekly_trajectory": weeks,
    }


@mcp.tool()
def get_weekly_shopify_report(client: Any, week: str = "latest") -> dict:
    """
    FULL weekly Shopify/e-commerce report for one client: orders, total
    sales (USD), net items sold, AOV, prior-year comparison, per-product
    breakdown, and data caveats — straight from the weekly pull ingest.
    'week' accepts a week-start date ('2026-10-19'), an ISO week label
    ('2026-W42'), or 'latest' (default = most recent week with data).
    Natural questions: "give me Groove Life's weekly Shopify report",
    "Outdoor Vitals sales last week".
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            c = _resolve_client(cur, client)
            if not c:
                return {"error": f"no client matching '{client}'",
                        "hint": "call list_clients for valid slugs"}
            if week.lower() in ("latest", "last", "current", "now", ""):
                cur.execute(
                    """SELECT week_start, week_end, orders, revenue, aov, metrics
                       FROM shopify_weekly WHERE client_id=%(cid)s
                       ORDER BY week_start DESC LIMIT 1""",
                    {"cid": c["id"]})
                rows = cur.fetchall()
            else:
                start, end, label, kind = _period_bounds(week)
                if start is None or start == "__latest__" or kind != "week":
                    return {"error": f"could not parse week '{week}'",
                            "hint": "use '2026-10-19', '2026-W42', or 'latest'"}
                cur.execute(
                    """SELECT week_start, week_end, orders, revenue, aov, metrics
                       FROM shopify_weekly
                       WHERE client_id=%(cid)s AND week_start=%(ws)s""",
                    {"cid": c["id"], "ws": start})
                rows = cur.fetchall()
            if not rows:
                return {"client": c["name"], "slug": c["slug"],
                        "note": "no weekly Shopify row for this exact week for this client",
                        "hint": "weekly rows are keyed by their Monday week_start; try a nearby Monday"}
            r = rows[0]
            m = r["metrics"] or {}
    return {
        "client": c["name"], "slug": c["slug"],
        "week_start": r["week_start"].isoformat(),
        "week_end": r["week_end"].isoformat(),
        "orders": r["orders"],
        "revenue_usd": float(r["revenue"]) if r["revenue"] is not None else None,
        "aov_usd": float(r["aov"]) if r["aov"] is not None else None,
        "net_items_sold": m.get("net_items_sold"),
        "total_sales_usd": m.get("total_sales_usd"),
        "total_sales_ex_exclusions_usd": m.get("total_sales_ex_exclusions_usd"),
        "excluded_artifact_sales_usd": m.get("excluded_artifact_sales_usd"),
        "prior_year": m.get("prior_year"),
        "products": m.get("products"),
        "caveats": m.get("caveats"),
        "no_shopify": m.get("no_shopify", False),
    }


@mcp.tool()
def get_monthly_shopify_report(client: Any, month: str = "latest") -> dict:
    """
    FULL monthly Shopify/e-commerce report for one client: month total
    orders, revenue, AOV, net items sold, the per-week breakdown inside
    the month, plus that month's Shopify report sections when they
    exist (GA4 / GSC are separate tools: get_ga4_summary, get_gsc_summary). 'month' accepts '2026-10' style or 'latest' (default
    = most recent month with data). Natural questions: "give me Winona's
    monthly Shopify report", "The Swell Score September sales".
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            c = _resolve_client(cur, client)
            if not c:
                return {"error": f"no client matching '{client}'",
                        "hint": "call list_clients for valid slugs"}
            cur.execute(
                "SELECT to_char(max(week_start), 'YYYY-MM') AS latest FROM shopify_weekly WHERE client_id=%(cid)s",
                {"cid": c["id"]})
            latest = cur.fetchone()["latest"]
            if not latest:
                return {"client": c["name"], "slug": c["slug"],
                        "note": "no Shopify data ingested yet for this client"}
            month = (month or "").strip()
            if month.lower() in ("latest", "last", "current", "now", ""):
                mlabel = latest
            elif re.fullmatch(r"\d{4}-\d{2}", month):
                mlabel = month
            else:
                return {"error": f"could not parse month '{month}'",
                        "hint": "use '2026-10' style or 'latest'"}

            cur.execute(
                """SELECT week_start, week_end, orders, revenue, aov, metrics
                   FROM shopify_weekly
                   WHERE client_id=%(cid)s AND to_char(week_start, 'YYYY-MM')=%(m)s
                   ORDER BY week_start""",
                {"cid": c["id"], "m": mlabel})
            rows = cur.fetchall()
            weeks = []
            totals = {"orders": 0, "revenue_usd": 0.0, "net_items_sold": 0}
            for r in rows:
                m = r["metrics"] or {}
                weeks.append({
                    "week_start": r["week_start"].isoformat(),
                    "week_end": r["week_end"].isoformat(),
                    "orders": r["orders"],
                    "revenue_usd": float(r["revenue"]) if r["revenue"] is not None else None,
                    "aov_usd": float(r["aov"]) if r["aov"] is not None else None,
                    "net_items_sold": m.get("net_items_sold"),
                    "total_sales_usd": m.get("total_sales_usd"),
                })
                if r["orders"]:
                    totals["orders"] += r["orders"]
                if r["revenue"]:
                    totals["revenue_usd"] += float(r["revenue"])
                if m.get("net_items_sold"):
                    totals["net_items_sold"] += m["net_items_sold"]
            # full monthly report sections for this period (GSC/GA4/AI snapshot/sales)
            cur.execute(
                """SELECT section_name, columns, rows
                   FROM shopify_report_sections
                   WHERE client_id=%(cid)s AND report_period=%(m)s
                     AND section_name !~ ' (ga4|gsc_|meta$|ai_snapshot)'
                   ORDER BY section_name""",
                {"cid": c["id"], "m": mlabel})
            sections = cur.fetchall()
            for s in sections:
                s["rows"] = s["rows"][:50]  # cap per-section rows for Slack-sized payloads

    return {
        "client": c["name"], "slug": c["slug"], "month": mlabel,
        "month_totals": totals if rows else None,
        "weeks": weeks,
        "monthly_report_sections": sections,
        "sections_note": "rows capped at 50 per section; call get_shopify_report for uncapped" if sections else None,
    }



@mcp.tool()
def get_all_clients_weekly_ai_visibility(week: str = "latest") -> dict:
    """
    LATEST-WEEK AI VISIBILITY FOR ALL CLIENTS IN ONE CALL (built for Slack
    agents). For every client in the database, aggregates its most recent
    week of AI-visibility data: per-platform averages (visibility score
    0-10, mention rate), total queries tested, overall average score, and
    week-over-week delta vs that client's previous week. 'week' is reserved
    for future use; the current implementation always uses each client's
    own latest week with data. Natural questions: "how did everyone do in
    AI visibility last week?", "give me the weekly AI visibility for all
    clients".
    """
    from datetime import timedelta
    out = []
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT id, name, slug FROM clients ORDER BY name")
            clients = cur.fetchall()
            for cl in clients:
                cid = cl["id"]
                cur.execute(
                    "SELECT max(check_date) AS latest FROM ai_visibility_checks WHERE client_id=%(cid)s",
                    {"cid": cid})
                latest = cur.fetchone()["latest"]
                if not latest:
                    out.append({"client": cl["name"], "slug": cl["slug"],
                                "note": "no AI visibility data ingested yet"})
                    continue
                start = latest - timedelta(days=latest.isoweekday() - 1)
                end = start + timedelta(days=6)
                prev_start, prev_end = start - timedelta(days=7), start - timedelta(days=1)
                cur.execute(
                    """
                    SELECT platform, count(*) AS queries_tested,
                           avg(visibility_score) AS avg_visibility_score,
                           sum(CASE WHEN visibility_score > 0 THEN 1 ELSE 0 END) AS mentions_found
                    FROM ai_visibility_checks
                    WHERE client_id = %(cid)s AND check_date BETWEEN %(s)s AND %(e)s
                    GROUP BY platform ORDER BY platform
                    """, {"cid": cid, "s": start, "e": end})
                platforms = cur.fetchall()
                cur.execute(
                    """
                    SELECT avg(visibility_score) AS av, count(*) AS q
                    FROM ai_visibility_checks
                    WHERE client_id = %(cid)s AND check_date BETWEEN %(s)s AND %(e)s
                    """, {"cid": cid, "s": start, "e": end})
                ov = cur.fetchone()
                cur.execute(
                    """
                    SELECT avg(visibility_score) AS av
                    FROM ai_visibility_checks
                    WHERE client_id = %(cid)s AND check_date BETWEEN %(s)s AND %(e)s
                    """, {"cid": cid, "s": prev_start, "e": prev_end})
                prev = cur.fetchone()["av"]
                for r in platforms:
                    r["avg_visibility_score"] = _num(r["avg_visibility_score"])
                    r["mention_rate_pct"] = _num(100.0 * r["mentions_found"] / r["queries_tested"]) if r["queries_tested"] else None
                    r.pop("mentions_found", None)
                overall = _num(ov["av"]) if ov and ov["av"] is not None else None
                prev = _num(prev)
                row = {
                    "client": cl["name"], "slug": cl["slug"],
                    "week": start.isoformat(), "week_end": end.isoformat(),
                    "overall_avg_visibility": overall,
                    "total_queries": ov["q"] if ov else 0,
                    "platforms": platforms,
                }
                if prev is not None and overall is not None:
                    row["prev_week_avg_visibility"] = _num(prev)
                    row["wow_delta"] = _num(overall - prev)
                out.append(row)
    out.sort(key=lambda r: (-(r.get("overall_avg_visibility") if r.get("overall_avg_visibility") is not None else -1),
                            r["client"]))
    return {
        "description": "latest week of AI-visibility data per client, sorted best-first (visibility score is 0-10)",
        "clients_with_data": sum(1 for r in out if "note" not in r),
        "clients_without_data": sum(1 for r in out if "note" in r),
        "results": out,
    }


# ---------------------------------------------------------------------------
# Audience research (Reddit / YouTube comments + LLM analysis)
# research_sources -> research_comments -> research_comment_analysis.
# Plain SQL only - no embedding model is loaded, so these stay fast and safe
# on the 1GB droplet. Low-signal / spam comments are never analyzed, so any
# filter that goes through the analysis (questions, topics, sentiment,
# brand) already excludes them.
# ---------------------------------------------------------------------------

def _research_client(cur, client):
    cli = _resolve_client(cur, client)
    if not cli:
        return None, {"error": f"no client matching '{client}'",
                      "hint": "call list_clients for valid slugs"}
    return cli, None


def _platform_ok(platform):
    p = (platform or "").strip().lower()
    if p not in ("", "reddit", "youtube"):
        return None, {"error": "platform must be 'reddit', 'youtube' or empty"}
    return p, None


def _coverage(cur, cid):
    cur.execute(
        """SELECT (SELECT count(*) FROM research_comments WHERE client_id = %(c)s) AS comments,
                  (SELECT count(*) FROM research_comment_analysis WHERE client_id = %(c)s) AS analyzed""",
        {"c": cid})
    r = cur.fetchone()
    pct = round(100 * r["analyzed"] / r["comments"], 1) if r["comments"] else None
    out = {"comments": r["comments"], "analyzed": r["analyzed"], "analyzed_pct": pct}
    if pct is not None and pct < 90:
        out["warning"] = (f"only {pct}% of comments are analyzed - questions / topics / "
                          "sentiment reflect that subset, not all comments")
    return out


def _iso(v):
    return v.isoformat() if hasattr(v, "isoformat") else v


@mcp.tool()
def get_research_overview(client: Any) -> dict:
    """
    Compact overview of the Reddit / YouTube audience research for one
    client: how many threads/videos and comments, which subreddits /
    channels it comes from, date range, how many real questions were
    extracted, overall sentiment split, the brands people talk about most
    (with positive/negative counts), and the top discussion topics.
    Start here for "what are people saying about Winona online?",
    "what does the Reddit research show for Outdoor Vitals?". Then use
    get_research_questions / get_research_topics / get_research_comments /
    get_research_sources for the detail.
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            cli, err = _research_client(cur, client)
            if err:
                return err
            cid = cli["id"]
            cur.execute(
                """SELECT platform, count(*) AS sources,
                          min(published_at) AS first_published, max(published_at) AS last_published,
                          max(fetched_at) AS last_fetched
                     FROM research_sources WHERE client_id = %s GROUP BY platform""", (cid,))
            sources = cur.fetchall()
            if not sources:
                return {"client": cli["name"], "slug": cli["slug"],
                        "note": "no Reddit / YouTube research ingested for this client"}
            for s in sources:
                for k in ("first_published", "last_published", "last_fetched"):
                    s[k] = _iso(s[k])
            cur.execute(
                """SELECT container AS subreddit, count(*) AS threads
                     FROM research_sources
                    WHERE client_id = %s AND platform = 'reddit' AND container IS NOT NULL
                    GROUP BY container ORDER BY threads DESC LIMIT 8""", (cid,))
            communities = cur.fetchall()
            coverage = _coverage(cur, cid)
            cur.execute(
                """SELECT count(*) FILTER (WHERE is_question) AS questions,
                          count(*) FILTER (WHERE sentiment = 'positive') AS positive,
                          count(*) FILTER (WHERE sentiment = 'negative') AS negative,
                          count(*) FILTER (WHERE sentiment = 'neutral') AS neutral,
                          count(*) FILTER (WHERE sentiment = 'mixed') AS mixed
                     FROM research_comment_analysis WHERE client_id = %s""", (cid,))
            agg = cur.fetchone()
            cur.execute(
                """SELECT mode() WITHIN GROUP (ORDER BY sentiment_target) AS brand, count(*) AS mentions,
                          count(*) FILTER (WHERE sentiment = 'positive') AS positive,
                          count(*) FILTER (WHERE sentiment = 'negative') AS negative
                     FROM research_comment_analysis
                    WHERE client_id = %s AND sentiment_target IS NOT NULL
                    GROUP BY lower(sentiment_target)
                    ORDER BY mentions DESC LIMIT 10""", (cid,))
            brands = cur.fetchall()
            cur.execute(
                """SELECT lower(t.tag) AS topic, count(*) AS comments
                     FROM research_comment_analysis a, jsonb_array_elements_text(a.topics) t(tag)
                    WHERE a.client_id = %s GROUP BY 1 ORDER BY 2 DESC LIMIT 10""", (cid,))
            topics = cur.fetchall()
    return {"client": cli["name"], "slug": cli["slug"],
            "sources_by_platform": sources,
            "top_subreddits": communities,
            "coverage": coverage,
            "questions_extracted": agg["questions"],
            "sentiment": {k: agg[k] for k in ("positive", "negative", "neutral", "mixed")},
            "most_discussed_brands": brands,
            "top_topics": topics}


@mcp.tool()
def get_research_questions(client: Any, search: str = "", topic: str = "",
                           platform: str = "", limit: int = 20) -> dict:
    """
    Real questions the client's audience asks on Reddit / YouTube,
    extracted from comments and rewritten as clean standalone questions,
    most-upvoted first (duplicates merged). Answers "what questions do
    people ask about menopause HRT?" (Winona), "what do hikers ask about
    sleeping bags?" (Outdoor Vitals) - great raw material for FAQ and
    content ideas.
    search - keyword(s) that must appear in the question, e.g. 'price'.
    topic - only questions tagged with this topic (see get_research_topics).
    platform - 'reddit', 'youtube' or empty for both.
    Each question comes with its upvote score and the thread/video it
    came from.
    """
    p, err = _platform_ok(platform)
    if err:
        return err
    with get_conn() as conn:
        with conn.cursor() as cur:
            cli, err = _research_client(cur, client)
            if err:
                return err
            cur.execute(
                """SELECT DISTINCT ON (lower(a.question_text))
                          a.question_text AS question, rc.score, rc.platform,
                          rs.title AS source_title, rs.url AS source_url, rs.container AS subreddit,
                          a.topics
                     FROM research_comment_analysis a
                     JOIN research_comments rc ON rc.id = a.comment_id
                     JOIN research_sources rs ON rs.id = rc.source_id
                    WHERE a.client_id = %(c)s AND a.is_question AND a.question_text IS NOT NULL
                      AND (%(p)s = '' OR rc.platform = %(p)s)
                      AND (%(s)s = '' OR a.question_text ILIKE '%%' || %(s)s || '%%')
                      AND (%(t)s = '' OR EXISTS (SELECT 1 FROM jsonb_array_elements_text(a.topics) x(tag)
                                                  WHERE lower(x.tag) = lower(%(t)s)))
                    ORDER BY lower(a.question_text), rc.score DESC NULLS LAST""",
                {"c": cli["id"], "p": p, "s": (search or "").strip(), "t": (topic or "").strip()})
            rows = cur.fetchall()
            coverage = _coverage(cur, cli["id"])
    rows.sort(key=lambda r: -(r["score"] or 0))
    return {"client": cli["name"], "slug": cli["slug"],
            "filters": {"search": search or None, "topic": topic or None, "platform": p or None},
            "matching_questions": len(rows),
            "questions": rows[:max(1, min(int(limit), 100))],
            "coverage": coverage}


@mcp.tool()
def get_research_topics(client: Any, platform: str = "", limit: int = 20) -> dict:
    """
    What the client's audience talks about on Reddit / YouTube: the most
    common discussion topics (e.g. 'price', 'durability', 'side
    effects'), each with how many comments, how many are questions, the
    positive / negative split, and two example questions. Answers "what
    topics come up most for Rootganic?", "what do people complain about
    in the Swell Score research?". Topic names can be passed to
    get_research_questions(topic=...) or get_research_comments for detail.
    """
    p, err = _platform_ok(platform)
    if err:
        return err
    with get_conn() as conn:
        with conn.cursor() as cur:
            cli, err = _research_client(cur, client)
            if err:
                return err
            # 1) topic counts - only touches research_comments when a
            #    platform filter needs it (the join is the slow part).
            plat_join = ("JOIN research_comments rc ON rc.id = a.comment_id AND rc.platform = %(p)s"
                         if p else "")
            cur.execute(
                f"""SELECT lower(x.tag) AS topic, count(*) AS comments,
                           count(*) FILTER (WHERE a.is_question) AS questions,
                           count(*) FILTER (WHERE a.sentiment = 'positive') AS positive,
                           count(*) FILTER (WHERE a.sentiment = 'negative') AS negative
                      FROM research_comment_analysis a {plat_join},
                           jsonb_array_elements_text(a.topics) x(tag)
                     WHERE a.client_id = %(c)s
                     GROUP BY 1 ORDER BY comments DESC LIMIT %(l)s""",
                {"c": cli["id"], "p": p, "l": max(1, min(int(limit), 100))})
            rows = cur.fetchall()
            # 2) two most-upvoted example questions for just those topics
            if rows:
                cur.execute(
                    """SELECT topic, (array_agg(question_text ORDER BY score DESC NULLS LAST))[1:2] AS ex
                         FROM (SELECT lower(x.tag) AS topic, a.question_text, rc.score
                                 FROM research_comment_analysis a
                                 JOIN research_comments rc ON rc.id = a.comment_id,
                                      jsonb_array_elements_text(a.topics) x(tag)
                                WHERE a.client_id = %(c)s AND a.is_question
                                  AND a.question_text IS NOT NULL
                                  AND (%(p)s = '' OR rc.platform = %(p)s)
                                  AND lower(x.tag) = ANY(%(t)s)) q
                        GROUP BY topic""",
                    {"c": cli["id"], "p": p, "t": [r["topic"] for r in rows]})
                ex = {r["topic"]: r["ex"] for r in cur.fetchall()}
                for r in rows:
                    r["example_questions"] = ex.get(r["topic"]) or []
            coverage = _coverage(cur, cli["id"])
    return {"client": cli["name"], "slug": cli["slug"], "platform": p or None,
            "topics": rows, "coverage": coverage}


@mcp.tool()
def get_research_comments(client: Any, search: str = "", sentiment: str = "",
                          about: str = "", topic: str = "", platform: str = "",
                          limit: int = 15) -> dict:
    """
    The most-upvoted actual comments from the client's Reddit / YouTube
    research, filtered to what was asked. Answers "what are people saying
    about Midi Health in Winona's research?" (about='Midi'), "show
    negative comments about price for Rootganic" (sentiment='negative',
    topic='price'), "comments mentioning 'warranty'" (search='warranty').
    search - keyword(s) in the comment text.
    sentiment - positive | negative | neutral | mixed.
    about - a brand / product the comment is about (the client or a
      competitor; partial, case-insensitive).
    topic - a topic tag (see get_research_topics).
    platform - 'reddit', 'youtube' or empty.
    Comment text is cut to 600 characters. Sentiment / about / topic
    filters only see analyzed comments (see coverage).
    """
    p, err = _platform_ok(platform)
    if err:
        return err
    sent = (sentiment or "").strip().lower()
    if sent not in ("", "positive", "negative", "neutral", "mixed"):
        return {"error": "sentiment must be positive, negative, neutral, mixed or empty"}
    needs_analysis = bool(sent or (about or "").strip() or (topic or "").strip())
    with get_conn() as conn:
        with conn.cursor() as cur:
            cli, err = _research_client(cur, client)
            if err:
                return err
            cur.execute(
                f"""SELECT left(rc.body, 600) AS comment, rc.score, rc.platform, rc.posted_at,
                           a.sentiment, a.sentiment_target AS about, a.topics,
                           rs.title AS source_title, rs.url AS source_url, rs.container AS subreddit
                      FROM research_comments rc
                      {'JOIN' if needs_analysis else 'LEFT JOIN'} research_comment_analysis a ON a.comment_id = rc.id
                      JOIN research_sources rs ON rs.id = rc.source_id
                     WHERE rc.client_id = %(c)s
                       AND (%(p)s = '' OR rc.platform = %(p)s)
                       AND (%(s)s = '' OR rc.body ILIKE '%%' || %(s)s || '%%')
                       AND (%(se)s = '' OR a.sentiment = %(se)s)
                       AND (%(ab)s = '' OR a.sentiment_target ILIKE '%%' || %(ab)s || '%%')
                       AND (%(t)s = '' OR EXISTS (SELECT 1 FROM jsonb_array_elements_text(a.topics) x(tag)
                                                   WHERE lower(x.tag) = lower(%(t)s)))
                       AND length(rc.body) >= 15
                     ORDER BY rc.score DESC NULLS LAST
                     LIMIT %(l)s""",
                {"c": cli["id"], "p": p, "s": (search or "").strip(), "se": sent,
                 "ab": (about or "").strip(), "t": (topic or "").strip(),
                 "l": max(1, min(int(limit), 50))})
            rows = cur.fetchall()
            coverage = _coverage(cur, cli["id"])
    for r in rows:
        r["posted_at"] = _iso(r["posted_at"])
    return {"client": cli["name"], "slug": cli["slug"],
            "filters": {k: v for k, v in {"search": search, "sentiment": sent, "about": about,
                                          "topic": topic, "platform": p}.items() if v} or None,
            "comments": rows, "coverage": coverage}


@mcp.tool()
def get_research_sources(client: Any, platform: str = "", community: str = "",
                         search: str = "", limit: int = 15) -> dict:
    """
    The Reddit threads and YouTube videos behind the client's audience
    research, most-discussed first (by number of comments collected).
    Answers "which Reddit threads were researched for Winona?", "top
    YouTube videos in Outdoor Vitals' research", "threads from
    r/Ultralight". platform - 'reddit' | 'youtube' | empty;
    community - a subreddit name (partial); search - keyword in the title.
    """
    p, err = _platform_ok(platform)
    if err:
        return err
    with get_conn() as conn:
        with conn.cursor() as cur:
            cli, err = _research_client(cur, client)
            if err:
                return err
            cur.execute(
                """SELECT rs.platform, rs.title, rs.url, rs.container AS subreddit, rs.published_at,
                          count(rc.id) AS comments_collected, max(rc.score) AS top_comment_score
                     FROM research_sources rs
                     LEFT JOIN research_comments rc ON rc.source_id = rs.id
                    WHERE rs.client_id = %(c)s
                      AND (%(p)s = '' OR rs.platform = %(p)s)
                      AND (%(cm)s = '' OR rs.container ILIKE '%%' || %(cm)s || '%%')
                      AND (%(s)s = '' OR rs.title ILIKE '%%' || %(s)s || '%%')
                    GROUP BY rs.id
                    ORDER BY comments_collected DESC LIMIT %(l)s""",
                {"c": cli["id"], "p": p, "cm": re.sub(r"^/?r/", "", (community or "").strip(), flags=re.I).strip("/"),
                 "s": (search or "").strip(), "l": max(1, min(int(limit), 50))})
            rows = cur.fetchall()
    for r in rows:
        r["published_at"] = _iso(r["published_at"])
    return {"client": cli["name"], "slug": cli["slug"],
            "filters": {k: v for k, v in {"platform": p, "community": community,
                                          "search": search}.items() if v} or None,
            "sources": rows}


def _comment_link(platform, url, external_id, permalink):
    if platform == "reddit" and permalink:
        return permalink if permalink.startswith("http") else "https://www.reddit.com" + permalink
    if platform == "youtube" and url and external_id:
        return f"{url}{'&' if '?' in url else '?'}lc={external_id}"
    return url


@mcp.tool()
def get_client_questions(client: Any, intent: str = "", theme: str = "",
                         limit: int = 50) -> dict:
    """
    The client-ready list of top customer questions (usually 50) built from
    the client's Reddit / YouTube research by client_questions.py: thousands
    of raw questions grouped into near-duplicates, junk removed, each
    rewritten as one clean question and ranked by how many different people
    ask it. Use this - not get_research_questions - for "what are the top
    questions Groove Life's customers ask?", FAQ / content plans and client
    reports. Each item has the question, theme, intent, competitors named,
    people asking, upvotes, platforms and up to 3 real example comments
    with links.
    intent - only 'buying', 'comparison', 'problem', 'how_to',
             'product_info' or 'other'.
    theme - only questions whose theme contains this text, e.g. 'belts'.
    """
    intent = (intent or "").strip().lower()
    if intent and intent not in ("buying", "comparison", "problem", "how_to", "product_info", "other"):
        return {"error": "intent must be buying, comparison, problem, how_to, product_info, other or empty"}
    with get_conn() as conn:
        with conn.cursor() as cur:
            cli, err = _research_client(cur, client)
            if err:
                return err
            cur.execute(
                """SELECT rank, question, theme, intent, competitors, askers, mentions,
                          total_score, platforms, example_comment_ids, run_at, model
                     FROM v_client_questions
                    WHERE client_id = %(c)s
                      AND (%(i)s = '' OR intent = %(i)s)
                      AND (%(t)s = '' OR theme ILIKE '%%' || %(t)s || '%%')
                    ORDER BY rank LIMIT %(l)s""",
                {"c": cli["id"], "i": intent, "t": (theme or "").strip(),
                 "l": max(1, min(int(limit), 100))})
            items = cur.fetchall()
            if not items and not intent and not theme:
                return {"client": cli["name"], "slug": cli["slug"],
                        "note": "no curated question list yet - run client_questions.py "
                                f"--client {cli['slug']}"}
            ids = sorted({i for it in items for i in (it["example_comment_ids"] or [])})
            examples = {}
            if ids:
                cur.execute(
                    """SELECT rc.id, left(rc.body, 400) AS text, rc.score, rc.platform,
                              rs.url, rs.title, rc.external_id, rc.raw->>'permalink' AS permalink
                         FROM research_comments rc JOIN research_sources rs ON rs.id = rc.source_id
                        WHERE rc.id = ANY(%s)""", (ids,))
                for r in cur.fetchall():
                    examples[r["id"]] = {
                        "text": r["text"], "score": r["score"], "platform": r["platform"],
                        "link": _comment_link(r["platform"], r["url"], r["external_id"], r["permalink"]),
                        "source_title": r["title"]}
    run_at = _iso(items[0]["run_at"]) if items else None
    for it in items:
        it["examples"] = [examples[i] for i in (it.pop("example_comment_ids") or []) if i in examples]
        it.pop("run_at")
        it.pop("model")
    return {"client": cli["name"], "slug": cli["slug"], "built_at": run_at,
            "filters": {k: v for k, v in {"intent": intent, "theme": theme}.items() if v} or None,
            "questions": items}


if __name__ == "__main__":
    import sys as _sys
    # Stdio transport for Claude Desktop (no URL needed — Claude launches
    # the subprocess). HTTP transport for remote/VPS MCP clients.
    if "--stdio" in _sys.argv or os.getenv("MCP_TRANSPORT") == "stdio":
        mcp.run(transport="stdio")
    else:
        mcp.run(transport="streamable-http")
