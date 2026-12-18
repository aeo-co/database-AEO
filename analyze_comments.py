"""
analyze_comments.py - LLM extraction pass over research_comments: pulls
out real questions, sentiment, and topic tags via OpenAI structured
output.

    python analyze_comments.py --client outdoor-vitals
    python analyze_comments.py --client outdoor-vitals --limit 50
    python analyze_comments.py --client outdoor-vitals --workers 8
    python analyze_comments.py --client outdoor-vitals --reanalyze

Only comments with no research_comment_analysis row yet are processed,
unless --reanalyze is given. Low-signal comments ([deleted]/[removed],
or under MIN_BODY_LEN characters) are skipped before spending a call on
them at all.

Batches BATCH_SIZE comments into one OpenAI call (not one call per
comment) - the real cost lever. Model is configurable via OPENAI_MODEL
(default gpt-6-luna since 2026-12-19; rows before that are gpt-4o-mini -
the model column says which). Reasoning models (gpt-5*/gpt-6*/o*) get
OPENAI_REASONING_EFFORT (default low) instead of temperature. In a
300-comment A/B with the same v2 prompt, luna dropped most of mini's
rhetorical / thread-only / statement "questions" at about the same cost.
"""
import argparse
import json
import os
import re
from concurrent.futures import ThreadPoolExecutor, as_completed

from dotenv import load_dotenv
from openai import OpenAI
from psycopg.types.json import Jsonb

from db import get_conn

load_dotenv()

MODEL = os.getenv("OPENAI_MODEL", "gpt-6-luna")
REASONING_EFFORT = os.getenv("OPENAI_REASONING_EFFORT", "low")
IS_REASONING_MODEL = MODEL.startswith(("gpt-5", "gpt-6", "o1", "o3", "o4"))
BATCH_SIZE = 25
# Bump when SYSTEM_PROMPT changes meaning, so rows from different prompts can be
# told apart (research_comment_analysis.prompt_version). v1 = original prompt
# (all rows before 2026-12-11); v2 = stricter question detection.
PROMPT_VERSION = "v2"
MIN_BODY_LEN = 8
DELETED = {"[deleted]", "[removed]"}

# Generic acknowledgments/reactions with no extractable signal on their own -
# analyze_batch() sends each comment's body in isolation (no parent/thread
# text), so an isolated "thanks"/"yes"/"same" can never yield a real
# question, topic, or sentiment_target no matter how good the model is.
# Matched post-normalization (lowercased, punctuation stripped), so
# "Thanks!!", "Thanks.", "thanks" all match the same entry. Deliberately
# excludes anything that could carry real signal even standalone - "why"
# (a literal one-word question), "yes"/"no" are kept OUT on purpose only
# where ambiguous; short agreement/gratitude tokens with no possible
# target are the only entries here.
BOILERPLATE = {
    "thank you", "thanks", "thank you so much", "thanks so much", "thankyou",
    "thanks for the feedback", "thanks for the suggestion", "thanks for sharing",
    "thanks for watching", "thanks for the idea", "youre welcome", "you are welcome",
    "you are so welcome", "glad it was helpful", "same", "same here", "lol", "this",
    "me too", "nice", "awesome", "exactly", "ok", "yep", "this is the way",
    "yes", "no",
    # second pass, found by frequency-scanning the groove-life/outdoor-vitals
    "great video", "looks good", "looks legit", "cool thanks", "awesome thanks",
    "awesome thank you",
    # exact whole-comment match only (see _is_low_signal) - a real comment that
    # merely contains one of these phrases alongside actual content is untouched;
    # genuine brand/product mentions found during the same scan (e.g. standalone
    # "Hanks Belts", "suspenders", "Milanese band" answers) were deliberately
    # NOT added here since they carry real signal even standalone
    "dm if you still need one",
}

# Bot/scam templates seen repeating verbatim across real data (found by
# frequency-scanning the corpus, not guessed) - not organic engagement, and
# left unfiltered they'd burn an LLM call AND pollute topic/sentiment output
# with scam content unrelated to the client (e.g. "creatine" as a topic tag
# on a client that has nothing to do with it).
SPAM_SNIPPETS = (
    "dango.kit.com",
    "dr obela healing home",
    "i'm happy i am here alive i just got cured for",
    "dr aluda herbal medication",
    "info on the wire app using the handle name",  # giveaway phishing template
    "use an image sharing site like google photos imgur",  # repeated mod/bot instruction
)

# Reddit/platform automod messages, not a real user comment.
AUTOMOD_PREFIXES = (
    "thanks for posting in /r/",
    "welcome to r/",
)


def _normalize(body: str) -> str:
    b = (body or "").strip().lower()
    b = re.sub(r"[^a-z0-9\s]", "", b)
    return re.sub(r"\s+", " ", b).strip()

_client = None


def _openai() -> OpenAI:
    global _client
    if _client is None:
        # extra retries: with --workers, 429 rate-limit responses are expected
        _client = OpenAI(api_key=os.environ["OPENAI_API_KEY"], max_retries=6)
    return _client


RESULT_SCHEMA = {
    "type": "object",
    "properties": {
        "results": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "id": {"type": "integer"},
                    "is_question": {"type": "boolean"},
                    "question_text": {"type": ["string", "null"]},
                    "sentiment": {"type": "string", "enum": ["positive", "negative", "neutral", "mixed"]},
                    "sentiment_target": {"type": ["string", "null"]},
                    "topics": {"type": "array", "items": {"type": "string"}},
                },
                "required": ["id", "is_question", "question_text", "sentiment", "sentiment_target", "topics"],
                "additionalProperties": False,
            },
        },
    },
    "required": ["results"],
    "additionalProperties": False,
}

SYSTEM_PROMPT = (
    "You analyze online comments (Reddit/YouTube) about a brand's product niche. "
    "For each comment, determine: "
    "(1) is_question - true only if ALL of these hold: "
    "(a) the commenter is genuinely seeking information, advice or a recommendation "
    "from others - a direct question, or a clear request such as 'anyone know a good "
    "X?' or 'looking for recommendations for Y'; "
    "(b) it is not rhetorical, sarcastic, or an expression of opinion, surprise or "
    "agreement phrased with a question mark ('who even buys this?', 'doesn't sound "
    "like a good experience?', 'right?', 'are you kidding?'); "
    "(c) someone with no access to the thread could understand what is being asked "
    "- if the subject is only in the post or a parent comment it is false: 'what "
    "happened here?', 'which one?', 'how much?', 'source?', 'what about the blue "
    "one?', 'how long did it last?', 'same question here', 'wondering this too'; "
    "(d) it is about the product, brand, niche or a related practical topic, not "
    "pure social chatter ('are you ok?', 'how is she doing now?', 'where do you "
    "live?'). "
    "A statement is never a question: do NOT turn a statement, answer, complaint, "
    "decision, wish or opinion into a question. Wrong: 'I'm taking my business "
    "elsewhere' -> 'Should I take my business elsewhere?'; 'this video convinced me I "
    "need new boots' -> 'Should I get new boots?'; 'you can order it from Amazon' -> "
    "'Can you order it from Amazon?'. A comment that merely references a question or "
    "answer ('good question', 'thanks for answering') is false. When unsure, choose "
    "false. "
    "When true, question_text is the commenter's own question, rewritten only enough "
    "to stand alone (resolve 'it'/'this' to a subject the comment itself names); keep "
    "their meaning, add nothing they did not ask, and if they ask several things keep "
    "the main one. When false, question_text is null. "
    "(2) sentiment toward whichever brand/product is being discussed, and "
    "sentiment_target - the specific brand, product, or company PROPER NAME if one "
    "is explicitly mentioned (e.g. 'Zpacks', 'Dudley DeBosier'). Do NOT use a "
    "generic descriptive phrase ('best lawyers around', 'this company', 'they', "
    "'the service') as sentiment_target - if no actual proper name is stated, "
    "sentiment_target is null even though sentiment itself is still scored. "
    "(3) topics - 1 to 4 short lowercase tags for what the comment is about "
    "(e.g. 'price', 'durability', 'customer service'). "
    "Return exactly one result per input id, in the same order, with matching ids."
)


def _is_low_signal(body: str) -> bool:
    b = (body or "").strip()
    if b in DELETED:
        return True
    norm = _normalize(b)
    if len(norm) < MIN_BODY_LEN:
        # catches both genuinely short text AND anything that collapses to
        # near-nothing once punctuation/emoji are stripped - a pure-emoji
        # reaction can be >= 8 raw characters long but carries zero content
        return True
    if norm in BOILERPLATE:
        return True
    lower = b.lower()
    if any(s in lower for s in SPAM_SNIPPETS) or any(lower.startswith(p) for p in AUTOMOD_PREFIXES):
        return True
    return False


def fetch_unanalyzed(cur, client_id: int, limit, reanalyze: bool):
    sql = "SELECT rc.id, rc.body FROM research_comments rc "
    if not reanalyze:
        sql += "LEFT JOIN research_comment_analysis a ON a.comment_id = rc.id "
    sql += "WHERE rc.client_id = %(cid)s "
    if not reanalyze:
        sql += "AND a.id IS NULL "
    sql += "ORDER BY rc.id"
    if limit:
        sql += " LIMIT %(limit)s"
    cur.execute(sql, {"cid": client_id, "limit": limit})
    return cur.fetchall()


def analyze_batch(batch: list) -> tuple:
    """One OpenAI call covering up to BATCH_SIZE comments. Returns
    (valid_results, dropped_ids, (input_tokens, output_tokens)).

    Strict JSON-schema mode only enforces the *shape* of each result -
    it does not guarantee exactly one result per input id. The model can
    occasionally: omit an id (silently losing that comment), emit a
    stray id that doesn't belong to this batch at all (misattributing
    that result to an unrelated comment if stored blindly), or repeat
    the same id twice. So every returned id is checked against the ids
    actually sent in this batch, and de-duplicated (last one wins, same
    as the DB upsert would do anyway), before anything is accepted -
    valid_results always has at most one entry per id."""
    input_ids = {r["id"] for r in batch}
    payload = [{"id": r["id"], "text": r["body"][:2000]} for r in batch]
    resp = _openai().chat.completions.create(
        model=MODEL,
        # classification/extraction, not creative generation - consistency
        # run-to-run matters more than variety. Reasoning models reject
        # temperature; low effort keeps their (output-billed) thinking short.
        **({"reasoning_effort": REASONING_EFFORT} if IS_REASONING_MODEL else {"temperature": 0}),
        messages=[
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": json.dumps(payload)},
        ],
        response_format={"type": "json_schema", "json_schema": {
            "name": "comment_analysis", "schema": RESULT_SCHEMA, "strict": True,
        }},
    )
    raw_results = json.loads(resp.choices[0].message.content)["results"]
    by_id = {r["id"]: r for r in raw_results if r["id"] in input_ids}
    dropped_ids = input_ids - set(by_id)
    u = resp.usage
    usage = (u.prompt_tokens, u.completion_tokens) if u else (0, 0)
    return list(by_id.values()), dropped_ids, usage


def _no_nul(s):
    """Postgres text columns reject NUL (0x00) bytes outright. The model
    can echo a snippet of the original comment verbatim into question_text
    or topics, so if the source comment ever had a stray NUL in it (seen
    in real data), it can show up here too - strip it rather than let the
    whole batch's DB write fail on one field."""
    return s.replace("\x00", "") if isinstance(s, str) else s


def _store_result(cur, client_id: int, r: dict):
    cur.execute(
        """
        INSERT INTO research_comment_analysis
            (comment_id, client_id, is_question, question_text, sentiment,
             sentiment_target, topics, model, prompt_version)
        VALUES (%(comment_id)s, %(client_id)s, %(is_q)s, %(qtext)s, %(sentiment)s,
                %(target)s, %(topics)s, %(model)s, %(prompt_version)s)
        ON CONFLICT (comment_id) DO UPDATE SET
            is_question      = EXCLUDED.is_question,
            question_text    = EXCLUDED.question_text,
            sentiment        = EXCLUDED.sentiment,
            sentiment_target = EXCLUDED.sentiment_target,
            topics           = EXCLUDED.topics,
            model            = EXCLUDED.model,
            prompt_version   = EXCLUDED.prompt_version,
            analyzed_at       = now()
        """,
        {
            "comment_id": r["id"],
            "client_id": client_id,
            "is_q": r["is_question"],
            "qtext": _no_nul(r["question_text"]),
            "sentiment": r["sentiment"],
            "target": _no_nul(r["sentiment_target"]),
            "topics": Jsonb([_no_nul(t) for t in r["topics"]]),
            "model": MODEL,
            "prompt_version": PROMPT_VERSION,
        },
    )


def analyze_comments(client_slug: str, limit: int = None, reanalyze: bool = False,
                     batch_size: int = BATCH_SIZE, workers: int = 1) -> dict:
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT id, name FROM clients WHERE slug = %(s)s", {"s": client_slug})
            client = cur.fetchone()
            if not client:
                raise ValueError(f"no client matching '{client_slug}'")
            client_id = client["id"]
            rows = fetch_unanalyzed(cur, client_id, limit, reanalyze)

    candidates = [r for r in rows if not _is_low_signal(r["body"])]
    skipped_low_signal = len(rows) - len(candidates)
    by_id = {r["id"]: r for r in candidates}

    analyzed = questions_found = batches_run = 0
    tokens_in = tokens_out = 0
    total_batches = -(-len(candidates) // batch_size)
    errors = []
    dropped_ids = set()

    def process_batch(batch):
        """API call + DB write for one batch. Runs in a worker thread, so it
        touches no shared state: returns (results, dropped_ids, tokens, error)
        for the main thread to tally."""
        try:
            results, dropped, tokens = analyze_batch(batch)
        except Exception as e:
            return [], {r["id"] for r in batch}, None, f"batch starting at comment {batch[0]['id']}: {e}"
        try:
            with get_conn() as conn:
                with conn.cursor() as cur:
                    for r in results:
                        _store_result(cur, client_id, r)
        except Exception as e:
            # transient connection hiccup during the write, not the API
            # call - nothing in this batch committed (one transaction
            # per batch), so these ids genuinely need re-processing,
            # not just a lost stat count
            return ([], set(dropped) | {r["id"] for r in results}, tokens,
                    f"DB write failed for batch starting at comment {batch[0]['id']}: {e}")
        return results, set(dropped), tokens, None

    def run_pass(items):
        nonlocal analyzed, questions_found, batches_run, tokens_in, tokens_out
        still_dropped = set()
        batches = [items[i:i + batch_size] for i in range(0, len(items), batch_size)]
        with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
            for fut in as_completed([pool.submit(process_batch, b) for b in batches]):
                results, dropped, tokens, error = fut.result()
                still_dropped.update(dropped)
                if tokens:
                    batches_run += 1
                    tokens_in += tokens[0]
                    tokens_out += tokens[1]
                    if batches_run % 20 == 0:
                        print(f"[{client_slug}] batch {batches_run}/{total_batches}  "
                              f"tokens in={tokens_in:,} out={tokens_out:,}  errors={len(errors)}", flush=True)
                if error:
                    errors.append(error)
                for r in results:
                    analyzed += 1
                    if r["is_question"]:
                        questions_found += 1
        return still_dropped

    dropped_ids = run_pass(candidates)
    if dropped_ids:
        # one retry pass for anything the model dropped the first time -
        # usually recovers most of them
        dropped_ids = run_pass([by_id[i] for i in dropped_ids if i in by_id])

    return {
        "client": client["name"],
        "client_slug": client_slug,
        "candidates": len(candidates),
        "skipped_low_signal": skipped_low_signal,
        "analyzed": analyzed,
        "questions_found": questions_found,
        "batches_run": batches_run,
        "tokens_in": tokens_in,
        "tokens_out": tokens_out,
        "model": MODEL,
        "prompt_version": PROMPT_VERSION,
        "errors": errors,
        "dropped_comment_ids": sorted(dropped_ids),
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--client", required=True, help="client slug")
    ap.add_argument("--limit", type=int, default=None, help="max comments to analyze this run")
    ap.add_argument("--reanalyze", action="store_true", help="re-analyze comments that already have a result")
    ap.add_argument("--batch-size", type=int, default=BATCH_SIZE)
    ap.add_argument("--workers", type=int, default=1,
                    help="batches sent to OpenAI at once (default 1); same cost, faster")
    args = ap.parse_args()

    result = analyze_comments(
        args.client, limit=args.limit, reanalyze=args.reanalyze, batch_size=args.batch_size,
        workers=args.workers,
    )
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
