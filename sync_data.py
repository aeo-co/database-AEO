"""Reads for the n8n analytics-sync tables (ga4_by_source, ga4_by_channel_page,
gsc_totals, gsc_by_query_page). Used by the dashboard's "Live" views and meant
to be reused by the MCP tools.

Rules that hold throughout:
- Week and month rows were pulled from Google for that exact range, so they are
  read as stored - never rebuilt by adding up days (users and GSC totals don't add).
- is_partial marks a period that hasn't ended or hasn't settled yet ("so far").
- Totals come from ga4_by_source and gsc_totals. The breakdown tables are for
  top-N lists only: GSC hides anonymised queries, so query/page rows add up to
  less than the totals.
"""
from datetime import date
from typing import Optional

from db import get_conn

KINDS = ("day", "week", "month")
# How many periods of each kind the trend views return.
DEFAULT_LIMIT = {"day": 60, "week": 26, "month": 16}

# GA4 sessionSource values that are AI assistants. Matched against the host (or
# the bare name GA4 sometimes reports, e.g. 'perplexity', 'openai').
AI_SOURCE_SQL = r"""
CASE
  WHEN s ~* '(^|\.)(chatgpt\.com|openai\.com)$' OR s ~* '^(chatgpt|openai)$' THEN 'ChatGPT'
  WHEN s ~* '(^|\.)(gemini|bard)\.google\.com$' OR s ~* '^(gemini|bard)$' THEN 'Gemini'
  WHEN s ~* '(^|\.)perplexity\.ai$' OR s ~* '^perplexity$' THEN 'Perplexity'
  WHEN s ~* '(^|\.)claude\.ai$' OR s ~* '^claude$' THEN 'Claude'
  WHEN s ~* '(^|\.)copilot\.microsoft\.com$' OR s ~* 'm365copilot' OR s ~* '^copilot$' THEN 'Copilot'
  WHEN s ~* '(^|\.)meta\.ai$' THEN 'Meta AI'
  WHEN s ~* '(^|\.)(grok\.com|x\.ai)$' THEN 'Grok'
  WHEN s ~* '(^|\.)(chat\.)?deepseek\.com$' THEN 'DeepSeek'
END"""


def _engine(col: str) -> str:
    return AI_SOURCE_SQL.replace("s ~*", f"{col} ~*")


def _f(v):
    """Decimal / None -> JSON-friendly number."""
    if v is None:
        return None
    f = float(v)
    return int(f) if f.is_integer() else round(f, 4)


def _iso(v):
    return v.isoformat() if hasattr(v, "isoformat") else v


def _client(cur, client: str) -> Optional[dict]:
    cur.execute("SELECT id, name, slug FROM clients WHERE slug ILIKE %s OR name ILIKE %s",
                (client, client))
    return cur.fetchone()


def _check_kind(kind: str) -> str:
    if kind not in KINDS:
        raise ValueError(f"kind must be one of {', '.join(KINDS)}")
    return kind


def _period_start(cur, table: str, cid: int, kind: str, period: str) -> Optional[date]:
    """'latest' -> newest stored period_start of that kind; otherwise the given date."""
    if period and period != "latest":
        return date.fromisoformat(period[:10])
    cur.execute(f"SELECT max(period_start) AS p FROM {table} WHERE client_id = %s AND period_kind = %s",
                (cid, kind))
    return cur.fetchone()["p"]


# ---------------------------------------------------------------- GA4

def ga4_periods(client: str, kind: str = "month", limit: Optional[int] = None) -> dict:
    """GA4 totals per period (oldest first), with AI-assistant sessions by engine."""
    _check_kind(kind)
    n = max(1, min(limit or DEFAULT_LIMIT[kind], 400))
    with get_conn() as conn, conn.cursor() as cur:
        cli = _client(cur, client)
        if not cli:
            return {"error": f"no client matching '{client}'"}
        cur.execute(
            f"""WITH p AS (
                  SELECT DISTINCT period_start FROM ga4_by_source
                   WHERE client_id = %(c)s AND period_kind = %(k)s
                   ORDER BY period_start DESC LIMIT %(n)s)
                SELECT g.period_start, g.period_end, bool_or(g.is_partial) AS partial,
                       sum(g.sessions) AS sessions, sum(g.engaged_sessions) AS engaged,
                       sum(g.key_events) AS key_events, sum(g.total_revenue) AS revenue,
                       sum(g.event_count) AS events, max(g.loaded_at) AS loaded,
                       sum(g.sessions) FILTER (WHERE {_engine('g.session_source')} IS NOT NULL) AS ai_sessions
                  FROM ga4_by_source g JOIN p USING (period_start)
                 WHERE g.client_id = %(c)s AND g.period_kind = %(k)s
                 GROUP BY 1, 2 ORDER BY 1""",
            {"c": cli["id"], "k": kind, "n": n})
        rows = cur.fetchall()
        cur.execute(
            f"""SELECT period_start, {_engine('session_source')} AS engine, sum(sessions) AS sessions
                  FROM ga4_by_source
                 WHERE client_id = %(c)s AND period_kind = %(k)s AND period_start >= %(from)s
                   AND {_engine('session_source')} IS NOT NULL
                 GROUP BY 1, 2""",
            {"c": cli["id"], "k": kind, "from": rows[0]["period_start"] if rows else date.max})
        engines: dict = {}
        for r in cur.fetchall():
            engines.setdefault(r["period_start"], {})[r["engine"]] = _f(r["sessions"])
    periods = [{
        "period_start": _iso(r["period_start"]), "period_end": _iso(r["period_end"]),
        "partial": r["partial"], "sessions": _f(r["sessions"]), "engaged_sessions": _f(r["engaged"]),
        "key_events": _f(r["key_events"]), "revenue": _f(r["revenue"]), "events": _f(r["events"]),
        "ai_sessions": _f(r["ai_sessions"]) or 0, "ai_by_engine": engines.get(r["period_start"], {}),
    } for r in rows]
    return {"client": cli["name"], "slug": cli["slug"], "kind": kind, "periods": periods,
            "loaded_at": _iso(max((r["loaded"] for r in rows), default=None))}


GA4_DIMS = {
    "channel": ("ga4_by_channel_page", "channel_group", "purchase_revenue"),
    "page": ("ga4_by_channel_page", "landing_page", "purchase_revenue"),
    "source": ("ga4_by_source", "session_source", "total_revenue"),
}


def ga4_breakdown(client: str, kind: str = "month", period: str = "latest",
                  dim: str = "channel", limit: int = 25) -> dict:
    """Top channels / landing pages / sources for one GA4 period, by sessions."""
    _check_kind(kind)
    if dim not in GA4_DIMS:
        return {"error": f"dim must be one of {', '.join(GA4_DIMS)}"}
    table, col, rev = GA4_DIMS[dim]
    limit = max(1, min(limit, 200))
    with get_conn() as conn, conn.cursor() as cur:
        cli = _client(cur, client)
        if not cli:
            return {"error": f"no client matching '{client}'"}
        start = _period_start(cur, table, cli["id"], kind, period)
        if start is None:
            return {"client": cli["name"], "rows": [], "note": "no GA4 data synced for this client yet"}
        cur.execute(
            f"""SELECT {col} AS item, sum(sessions) AS sessions, sum(engaged_sessions) AS engaged,
                       sum(key_events) AS key_events, sum({rev}) AS revenue,
                       min(period_end) AS period_end, bool_or(is_partial) AS partial,
                       sum(sum(sessions)) OVER () AS total_sessions
                  FROM {table}
                 WHERE client_id = %s AND period_kind = %s AND period_start = %s
                 GROUP BY 1 ORDER BY sessions DESC, item LIMIT %s""",
            (cli["id"], kind, start, limit))
        rows = cur.fetchall()
    total = _f(rows[0]["total_sessions"]) if rows else 0
    return {
        "client": cli["name"], "dim": dim, "kind": kind,
        "period_start": _iso(start), "period_end": _iso(rows[0]["period_end"]) if rows else None,
        "partial": bool(rows and rows[0]["partial"]), "total_sessions": total,
        "rows": [{"item": r["item"], "sessions": _f(r["sessions"]), "engaged_sessions": _f(r["engaged"]),
                  "key_events": _f(r["key_events"]), "revenue": _f(r["revenue"]),
                  "share_pct": round(100 * float(r["sessions"]) / total, 1) if total else None}
                 for r in rows],
    }


# ---------------------------------------------------------------- GSC

def gsc_periods(client: str, kind: str = "month", limit: Optional[int] = None) -> dict:
    """Search Console site totals per period (oldest first). Web search only."""
    _check_kind(kind)
    n = max(1, min(limit or DEFAULT_LIMIT[kind], 400))
    with get_conn() as conn, conn.cursor() as cur:
        cli = _client(cur, client)
        if not cli:
            return {"error": f"no client matching '{client}'"}
        cur.execute(
            """SELECT period_start, period_end, is_partial, clicks, impressions, ctr, position, loaded_at
                 FROM gsc_totals
                WHERE client_id = %s AND period_kind = %s AND search_type = 'web'
                ORDER BY period_start DESC LIMIT %s""",
            (cli["id"], kind, n))
        rows = list(reversed(cur.fetchall()))
    periods = [{
        "period_start": _iso(r["period_start"]), "period_end": _iso(r["period_end"]),
        "partial": r["is_partial"], "clicks": r["clicks"], "impressions": r["impressions"],
        "ctr_pct": round(100 * r["ctr"], 2) if r["ctr"] is not None else None,
        "avg_position": round(r["position"], 1) if r["position"] is not None else None,
    } for r in rows]
    return {"client": cli["name"], "slug": cli["slug"], "kind": kind, "periods": periods,
            "loaded_at": _iso(max((r["loaded_at"] for r in rows), default=None))}


GSC_DIMS = {"query": "query", "page": "page", "country": "country", "device": "device"}


def gsc_breakdown(client: str, kind: str = "month", period: str = "latest",
                  dim: str = "query", limit: int = 25) -> dict:
    """Top queries / pages / countries / devices for one GSC period, by clicks.
    CTR is clicks / impressions; position is impression-weighted."""
    _check_kind(kind)
    if dim not in GSC_DIMS:
        return {"error": f"dim must be one of {', '.join(GSC_DIMS)}"}
    col = GSC_DIMS[dim]
    limit = max(1, min(limit, 200))
    with get_conn() as conn, conn.cursor() as cur:
        cli = _client(cur, client)
        if not cli:
            return {"error": f"no client matching '{client}'"}
        start = _period_start(cur, "gsc_by_query_page", cli["id"], kind, period)
        if start is None:
            return {"client": cli["name"], "rows": [], "note": "no Search Console data synced for this client yet"}
        cur.execute(
            f"""SELECT coalesce({col}, '(not set)') AS item, sum(clicks) AS clicks,
                       sum(impressions) AS impressions,
                       sum(position * impressions) / nullif(sum(impressions), 0) AS position,
                       min(period_end) AS period_end, bool_or(is_partial) AS partial,
                       sum(sum(clicks)) OVER () AS covered_clicks
                  FROM gsc_by_query_page
                 WHERE client_id = %s AND period_kind = %s AND period_start = %s AND search_type = 'web'
                 GROUP BY 1 ORDER BY clicks DESC, impressions DESC, item LIMIT %s""",
            (cli["id"], kind, start, limit))
        rows = cur.fetchall()
        cur.execute("""SELECT clicks FROM gsc_totals WHERE client_id = %s AND period_kind = %s
                          AND period_start = %s AND search_type = 'web'""", (cli["id"], kind, start))
        tot = cur.fetchone()
    covered = _f(rows[0]["covered_clicks"]) if rows else 0
    total = tot["clicks"] if tot else None
    out = {
        "client": cli["name"], "dim": dim, "kind": kind,
        "period_start": _iso(start), "period_end": _iso(rows[0]["period_end"]) if rows else None,
        "partial": bool(rows and rows[0]["partial"]),
        "rows": [{"item": r["item"], "clicks": _f(r["clicks"]), "impressions": _f(r["impressions"]),
                  "ctr_pct": round(100 * float(r["clicks"]) / float(r["impressions"]), 2) if r["impressions"] else None,
                  "avg_position": round(float(r["position"]), 1) if r["position"] is not None else None}
                 for r in rows],
    }
    if total:
        out["coverage_note"] = (f"These rows account for {covered:,} of the period's {total:,} clicks "
                                f"({round(100 * covered / total)}%). Google leaves out anonymised queries.")
    return out
