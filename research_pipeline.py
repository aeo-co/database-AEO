"""
research_pipeline.py - keep the Reddit / YouTube research current without
anyone touching a spreadsheet.

    python research_pipeline.py collect                 # discover + send to n8n
    python research_pipeline.py process                 # reconcile + analyze + question lists
    python research_pipeline.py status
    python research_pipeline.py collect --client groove-life --limit 20 --dry-run

The loop, once a week (deploy/research-*.timer):

  collect   1. discover: every Reddit thread / YouTube video an AI answer
               cited (ai_visibility_checks.urls) that is not in
               research_sources yet goes into research_url_queue (once per
               client + thread/video).
            2. send: POST each pending URL to the n8n comment downloader
               (N8N_RESEARCH_WEBHOOK). n8n fetches the comments and saves
               them through /api/ingest/reddit-comment and
               /api/ingest/youtube-comment, exactly as the sheet-driven
               workflow did.
  process   (a few hours later, once n8n is done)
            3. reconcile: a sent URL whose thread/video is now in
               research_sources is done; one still missing after
               SENT_TIMEOUT_H goes back to pending, and after MAX_ATTEMPTS
               it is marked failed (deleted threads, videos with comments
               off, ...).
            4. analyze: analyze_comments.py on every client's unanalyzed
               comments (v2 prompt; old rows are never touched).
            5. questions: rebuild the client-ready question list
               (client_questions.py) for a client once it has
               REBUILD_MIN_NEW (100) new questions since its last list, or
               its list is older than REBUILD_MAX_DAYS (30) and anything
               new came in (--force-lists: any new question).

Payload sent to n8n, one POST per URL:
    {"queue_id": 12, "client": "groove-life", "client_name": "Groove Life",
     "platform": "reddit" | "youtube", "url": "...", "external_id": "..."}
Set the n8n Webhook node to "Respond: Immediately" - the fetch can take a
while and this script does not wait for it.
When n8n has finished a URL, its last node reports back:
    POST /api/research/queue-result
    {"passphrase": "...", "queue_id": 12, "comments_saved": 37, "error": null}
That marks it done at once - including videos/threads with 0 comments,
which leave nothing in research_sources and would otherwise be re-sent -
or, with an error, re-queues it (failed after MAX_ATTEMPTS). An error saying
"no comments found" / "0 comments extracted" counts as done with 0 comments. Without the
callback, reconcile's SENT_TIMEOUT_H check is the fallback.

Only one run at a time: a Postgres advisory lock makes an overlapping run
exit straight away.
"""
import argparse
import json
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone

import httpx
from dotenv import load_dotenv

from db import get_conn

load_dotenv()

N8N_WEBHOOK = os.getenv("N8N_RESEARCH_WEBHOOK", "")
MAX_ATTEMPTS = 3
SENT_TIMEOUT_H = 24          # a sent URL not stored after this long is retried
MIN_QUESTIONS = 20           # fewer analyzed questions than this: no list built
REBUILD_MIN_NEW = 100        # rebuild a client's list once this many new questions came in...
REBUILD_MAX_DAYS = 30        # ...or its list is older than this and anything new arrived
LOCK_KEY = 72_513_001        # pg advisory lock id for this pipeline

# Pull a thread / video id out of a cited URL. Channel, playlist and wiki
# links have none and are left out - there is no comment thread to fetch.
ID_SQL = r"""
    CASE WHEN url ~* 'reddit\.com' THEN 'reddit' ELSE 'youtube' END AS platform,
    coalesce(substring(url from '(?i)reddit\.com/(?:r/[^/]+/)?comments/([a-z0-9]+)'),
             substring(url from '(?i)[?&]v=([A-Za-z0-9_-]{11})'),
             substring(url from '(?i)youtu\.be/([A-Za-z0-9_-]{11})'),
             substring(url from '(?i)youtube\.com/(?:shorts|embed|live)/([A-Za-z0-9_-]{11})')) AS external_id
"""


def log(msg):
    print(f"{datetime.now():%Y-%m-%d %H:%M:%S} {msg}", flush=True)


def _client_filter(cur, client):
    if not client:
        return None
    cur.execute("SELECT id FROM clients WHERE slug = %s", (client,))
    row = cur.fetchone()
    if not row:
        raise SystemExit(f"no client matching '{client}'")
    return row["id"]


def clean_url(platform, external_id, url):
    """The URL n8n gets: canonical, no tracking parameters."""
    if platform == "youtube":
        return f"https://www.youtube.com/watch?v={external_id}"
    base = url.split("?")[0].split("#")[0]
    return base if base.endswith("/") else base + "/"


# ---------------------------------------------------------------- collect --

def discover(cur, client_id=None):
    """Queue cited threads / videos that research_sources does not have."""
    cur.execute(
        f"""
        WITH cited AS (
            SELECT a.client_id, a.check_date, e->>'url' AS url
              FROM ai_visibility_checks a, jsonb_array_elements(a.urls) e
             WHERE e->>'url' ~* '(reddit\\.com|youtube\\.com|youtu\\.be)'
               AND (%(c)s::int IS NULL OR a.client_id = %(c)s)
        ), ids AS (
            SELECT client_id, check_date, url, {ID_SQL} FROM cited
        )
        SELECT i.client_id, i.platform, i.external_id,
               min(i.url) AS url, min(i.check_date) AS first_cited,
               max(i.check_date) AS last_cited, count(*) AS times_cited
          FROM ids i
         WHERE i.external_id IS NOT NULL
           AND NOT EXISTS (SELECT 1 FROM research_sources rs
                            WHERE rs.platform = i.platform AND rs.external_id = i.external_id)
         GROUP BY 1, 2, 3
        """,
        {"c": client_id},
    )
    found = cur.fetchall()
    added = 0
    for r in found:
        cur.execute(
            """
            INSERT INTO research_url_queue
                (client_id, platform, external_id, url, first_cited, last_cited, times_cited)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (client_id, platform, external_id) DO UPDATE
               SET last_cited = greatest(research_url_queue.last_cited, excluded.last_cited),
                   times_cited = excluded.times_cited
            RETURNING (xmax = 0) AS inserted
            """,
            (r["client_id"], r["platform"], r["external_id"],
             clean_url(r["platform"], r["external_id"], r["url"]),
             r["first_cited"], r["last_cited"], r["times_cited"]),
        )
        added += cur.fetchone()["inserted"]
    log(f"discover: {len(found)} cited threads/videos not in research, {added} newly queued")
    return added


def send(cur, conn, client_id=None, limit=None, dry_run=False, delay=10.0, platform=None,
         queue_ids=None):
    """POST pending URLs to the n8n comment downloader, most-cited first."""
    cur.execute(
        """
        SELECT q.id, q.platform, q.external_id, q.url, q.attempts, c.slug, c.name
          FROM research_url_queue q JOIN clients c ON c.id = q.client_id
         WHERE (CASE WHEN %(ids)s::int[] IS NULL
                     THEN q.status = 'pending' AND q.attempts < %(max)s
                     ELSE q.id = ANY(%(ids)s::int[]) END)    -- explicit re-send: any status
           AND (%(c)s::int IS NULL OR q.client_id = %(c)s)
           AND (%(p)s::text IS NULL OR q.platform = %(p)s)
         ORDER BY q.times_cited DESC, q.last_cited DESC, q.id
         LIMIT %(l)s
        """,
        {"max": MAX_ATTEMPTS, "c": client_id, "l": limit, "p": platform,
         "ids": list(queue_ids) if queue_ids else None},
    )
    todo = cur.fetchall()
    if dry_run:
        for r in todo[:20]:
            log(f"  would send [{r['slug']}] {r['platform']} {r['url']}")
        log(f"send (dry run): {len(todo)} pending URL(s)")
        return {"pending": len(todo)}
    if not todo:
        log("send: nothing pending")
        return {"sent": 0, "failed": 0}
    if not N8N_WEBHOOK:
        raise SystemExit("N8N_RESEARCH_WEBHOOK is not set in .env - nothing sent")

    sent = failed = 0
    for r in todo:
        payload = {"queue_id": r["id"], "client": r["slug"], "client_name": r["name"],
                   "platform": r["platform"], "url": r["url"], "external_id": r["external_id"]}
        attempts = r["attempts"] + 1
        # Mark it sent BEFORE posting: if the webhook only answers once the
        # workflow is done, n8n's callback (queue-result) lands before this
        # loop would otherwise record the send - and must not be overwritten.
        cur.execute(
            """UPDATE research_url_queue SET attempts = %s, status = 'sent',
                      sent_at = now(), last_error = NULL WHERE id = %s""",
            (attempts, r["id"]))
        conn.commit()
        err = None
        try:
            resp = httpx.post(N8N_WEBHOOK, json=payload,
                              timeout=httpx.Timeout(120, connect=15))
            if resp.status_code >= 300:
                err = f"n8n HTTP {resp.status_code}: {resp.text[:200]}"
        except httpx.ReadTimeout:
            pass            # n8n has it and is still working: stays 'sent', the callback will report
        except httpx.HTTPError as e:
            err = f"n8n unreachable: {e}"[:300]
        if err:
            failed += 1
            cur.execute(
                """UPDATE research_url_queue SET last_error = %s,
                          status = CASE WHEN %s >= %s THEN 'failed' ELSE 'pending' END
                    WHERE id = %s AND status = 'sent'""",
                (err, attempts, MAX_ATTEMPTS, r["id"]))
            log(f"  send failed [{r['slug']}] {r['url']}: {err}")
        else:
            sent += 1
        conn.commit()                       # progress survives a crash mid-run
        if failed >= 5 and sent == 0:
            log("send: first 5 sends all failed - stopping (is n8n up?)")
            break
        time.sleep(delay)
    log(f"send: {sent} sent to n8n, {failed} failed")
    return {"sent": sent, "failed": failed}


# ---------------------------------------------------------------- process --

def reconcile(cur, client_id=None):
    """Mark queued URLs done once n8n has stored them; retry or fail the rest."""
    cur.execute(
        """
        UPDATE research_url_queue q
           SET status = 'done', done_at = now(), last_error = NULL,
               comments = (SELECT count(*) FROM research_comments rc WHERE rc.source_id = rs.id)
          FROM research_sources rs
         WHERE rs.platform = q.platform AND rs.external_id = q.external_id
           AND q.status IN ('pending', 'sent', 'failed')
           AND (%(c)s::int IS NULL OR q.client_id = %(c)s)
        """,
        {"c": client_id},
    )
    done = cur.rowcount
    cur.execute(
        """
        UPDATE research_url_queue
           SET status = CASE WHEN attempts >= %(max)s THEN 'failed' ELSE 'pending' END,
               last_error = 'not stored by n8n within ' || %(h)s || 'h of sending'
         WHERE status = 'sent' AND sent_at < now() - make_interval(hours => %(h)s)
           AND (%(c)s::int IS NULL OR client_id = %(c)s)
        """,
        {"max": MAX_ATTEMPTS, "h": SENT_TIMEOUT_H, "c": client_id},
    )
    log(f"reconcile: {done} URL(s) now in research, {cur.rowcount} timed out (retry or failed)")
    return done


# n8n's "no comments found" / "0 comments extracted" is a finished URL, not a failure.
NO_COMMENTS_RE = re.compile(r"\b(no|0|zero)\s+comments?\b", re.I)
# Errors a retry can never fix: comments disabled / private (403), video or
# thread deleted (404). Failed on the first report instead of re-sent.
PERMANENT_RE = re.compile(r"\bstatus code (403|404)\b|\b(forbidden|not found|commentsDisabled)\b", re.I)


def record_result(queue_id, comments_saved=None, error=None):
    """n8n's callback when it has finished one URL (POST
    /api/research/queue-result). Success marks it done straight away - even
    with 0 comments, which would otherwise look like a failure and be
    re-sent; an error re-queues it, or fails it after MAX_ATTEMPTS
    (straight away for a permanent 403/404)."""
    error = (error or "").strip() or None
    if error and error.lower() in ("null", "none", "undefined", "false", "[]", "{}"):
        error = None                        # n8n expressions often turn an empty value into "null"
    if error and NO_COMMENTS_RE.search(error):
        error, comments_saved = None, 0     # n8n reports an empty thread/video as an error
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            """SELECT q.id, q.platform, q.external_id, q.attempts, q.status, c.slug
                 FROM research_url_queue q JOIN clients c ON c.id = q.client_id
                WHERE q.id = %s FOR UPDATE""", (queue_id,))
        q = cur.fetchone()
        if not q:
            raise LookupError(f"no queued URL with queue_id {queue_id}")
        if error:
            permanent = bool(PERMANENT_RE.search(error))
            status = "failed" if permanent or q["attempts"] >= MAX_ATTEMPTS else "pending"
            cur.execute(
                "UPDATE research_url_queue SET status = %s, last_error = %s WHERE id = %s",
                (status, ("n8n: " + error)[:500], queue_id))
        else:
            cur.execute(
                """SELECT count(rc.id) AS n FROM research_sources rs
                     LEFT JOIN research_comments rc ON rc.source_id = rs.id
                    WHERE rs.platform = %s AND rs.external_id = %s""",
                (q["platform"], q["external_id"]))
            stored = cur.fetchone()["n"]
            status = "done"
            cur.execute(
                """UPDATE research_url_queue SET status = 'done', done_at = now(),
                          last_error = NULL, comments = %s WHERE id = %s""",
                (max(stored, int(comments_saved or 0)), queue_id))
    return {"queue_id": queue_id, "client": q["slug"], "status": status}


def clients_to_analyze(cur, client_id=None):
    cur.execute(
        """
        SELECT c.slug, count(*) AS unanalyzed
          FROM research_comments rc
          JOIN clients c ON c.id = rc.client_id
          LEFT JOIN research_comment_analysis a ON a.comment_id = rc.id
         WHERE a.id IS NULL AND (%(c)s::int IS NULL OR rc.client_id = %(c)s)
         GROUP BY c.slug ORDER BY 2 DESC
        """,
        {"c": client_id},
    )
    return cur.fetchall()


def clients_needing_questions(cur, client_id=None, force=False):
    """Clients whose question list is due: none yet, or at least
    REBUILD_MIN_NEW new questions since the last list, or the last list is
    older than REBUILD_MAX_DAYS and something new came in. A rebuild is
    ~$0.13 of gpt-4.1, the biggest running cost - so a client with a
    handful of new questions waits instead of rebuilding every week.
    force: any client with anything new (process --force-lists)."""
    cur.execute(
        """
        WITH last AS (SELECT client_id, max(run_at) AS last_list
                        FROM client_questions GROUP BY client_id)
        SELECT c.slug, count(*) FILTER (WHERE a.is_question) AS questions,
               count(*) FILTER (WHERE a.is_question
                                  AND (l.last_list IS NULL OR a.analyzed_at > l.last_list)) AS new_questions,
               max(a.analyzed_at) AS last_analyzed, l.last_list
          FROM research_comment_analysis a
          JOIN clients c ON c.id = a.client_id
          LEFT JOIN last l ON l.client_id = c.id
         WHERE (%(c)s::int IS NULL OR a.client_id = %(c)s)
         GROUP BY c.id, c.slug, l.last_list
        """,
        {"c": client_id},
    )
    due = []
    for r in cur.fetchall():
        if r["questions"] < MIN_QUESTIONS:
            continue
        if r["last_list"] is None:
            r["why"] = "no list yet"
        elif r["new_questions"] >= REBUILD_MIN_NEW:
            r["why"] = f"{r['new_questions']} new questions"
        elif r["new_questions"] and (force or r["last_list"] < datetime.now(timezone.utc)
                                     - timedelta(days=REBUILD_MAX_DAYS)):
            r["why"] = f"{r['new_questions']} new questions, " + (
                "forced" if force else f"list older than {REBUILD_MAX_DAYS} days")
        else:
            if r["new_questions"]:
                log(f"questions: {r['slug']} waits - {r['new_questions']} new "
                    f"(< {REBUILD_MIN_NEW}), list from {r['last_list']:%Y-%m-%d}")
            continue
        due.append(r)
    return due


def process(client=None, workers=4, skip_questions=False, force_lists=False):
    from analyze_comments import analyze_comments
    from client_questions import build

    with get_conn() as conn, conn.cursor() as cur:
        cid = _client_filter(cur, client)
        reconcile(cur, cid)
        to_analyze = clients_to_analyze(cur, cid)

    totals = {"analyzed": 0, "questions_found": 0, "lists_built": [], "errors": []}
    for r in to_analyze:
        log(f"analyze: {r['slug']} - {r['unanalyzed']:,} unanalyzed comments")
        try:
            res = analyze_comments(r["slug"], workers=workers)
            totals["analyzed"] += res.get("analyzed", 0)
            totals["questions_found"] += res.get("questions_found", 0)
            log(f"  {r['slug']}: analyzed {res.get('analyzed', 0):,}, "
                f"questions {res.get('questions_found', 0):,}, errors {len(res.get('errors') or [])}")
        except Exception as e:                 # one client failing must not stop the rest
            totals["errors"].append(f"analyze {r['slug']}: {e}")
            log(f"  analyze {r['slug']} failed: {e}")

    if not skip_questions:
        with get_conn() as conn, conn.cursor() as cur:
            stale = clients_needing_questions(cur, cid, force=force_lists)
        for r in stale:
            log(f"questions: rebuilding {r['slug']} ({r['questions']:,} questions; {r['why']})")
            try:
                res = build(r["slug"])
                totals["lists_built"].append(r["slug"])
                log(f"  {r['slug']}: {res['final']} questions saved")
            except Exception as e:
                totals["errors"].append(f"questions {r['slug']}: {e}")
                log(f"  questions {r['slug']} failed: {e}")
    log("process: " + json.dumps(totals))
    return totals


# ----------------------------------------------------------------- status --

def status(client=None):
    with get_conn() as conn, conn.cursor() as cur:
        cid = _client_filter(cur, client)
        cur.execute(
            """
            SELECT c.slug, q.status, count(*) AS n, sum(coalesce(q.comments, 0)) AS comments
              FROM research_url_queue q JOIN clients c ON c.id = q.client_id
             WHERE (%(c)s::int IS NULL OR q.client_id = %(c)s)
             GROUP BY 1, 2 ORDER BY 1, 2
            """,
            {"c": cid},
        )
        rows = cur.fetchall()
        unanalyzed = clients_to_analyze(cur, cid)
    by_client = {}
    for r in rows:
        by_client.setdefault(r["slug"], {})[r["status"]] = r["n"]
        if r["status"] == "done":
            by_client[r["slug"]]["comments_stored"] = int(r["comments"])
    print(json.dumps({"queue": by_client,
                      "unanalyzed_comments": {r["slug"]: r["unanalyzed"] for r in unanalyzed}},
                     indent=2))


def _locked(fn):
    """Run fn holding the pipeline's advisory lock; skip if another run has it."""
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(%s) AS ok", (LOCK_KEY,))
        if not cur.fetchone()["ok"]:
            log("another research_pipeline run is in progress - exiting")
            return None
        try:
            return fn()
        finally:
            cur.execute("SELECT pg_advisory_unlock(%s)", (LOCK_KEY,))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("step", choices=["collect", "discover", "send", "process", "status"])
    ap.add_argument("--client", help="only this client slug")
    ap.add_argument("--limit", type=int, help="send at most this many URLs")
    ap.add_argument("--platform", choices=["reddit", "youtube"], help="send: only this platform")
    ap.add_argument("--queue-id", type=int, action="append", dest="queue_ids",
                    help="send: re-send this queue row whatever its status (repeatable)")
    ap.add_argument("--dry-run", action="store_true", help="collect/send: show what would be sent")
    ap.add_argument("--delay", type=float, default=10.0, help="seconds between n8n posts (default 10)")
    ap.add_argument("--workers", type=int, default=4, help="parallel analysis batches (default 4)")
    ap.add_argument("--skip-questions", action="store_true", help="process: don't rebuild question lists")
    ap.add_argument("--force-lists", action="store_true",
                    help="process: rebuild every list with anything new, ignoring the 100-question / 30-day rule")
    args = ap.parse_args()

    if args.step == "status":
        return status(args.client)

    def run():
        if args.step == "process":
            return process(args.client, workers=args.workers, skip_questions=args.skip_questions,
                           force_lists=args.force_lists)
        with get_conn() as conn, conn.cursor() as cur:
            cid = _client_filter(cur, args.client)
            commit = conn.rollback if args.dry_run else conn.commit   # dry run writes nothing
            if args.step in ("collect", "discover"):
                discover(cur, cid)
                if not args.dry_run:
                    conn.commit()
            if args.step in ("collect", "send"):
                reconcile(cur, cid)            # don't re-send what n8n already stored
                send(cur, conn, cid, limit=args.limit, dry_run=args.dry_run, delay=args.delay,
                     platform=args.platform, queue_ids=args.queue_ids)
            commit()

    _locked(run)


if __name__ == "__main__":
    sys.exit(main())
