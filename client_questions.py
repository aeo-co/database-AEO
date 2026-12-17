"""
client_questions.py - turn a client's thousands of extracted research
questions (research_comment_analysis) into a short, client-ready list.

    python client_questions.py --client groove-life
    python client_questions.py --client groove-life --top 50 --csv out.csv
    python client_questions.py --client groove-life --dry-run     # no DB write

Steps:
  1. Load every comment the analysis pass marked as a question (v1 and v2
     rows alike - old rows are not changed, step 4 re-judges them).
  2. Embed the question texts (local all-MiniLM-L6-v2, free) and group
     near-duplicates ("What leather belt should I buy?" / "Which brand of
     leather belt should I go for?") with sentence-transformers'
     community detection.
  3. Rank groups by how many different people ask (askers) plus
     engagement (log upvotes / replies), and keep the top --candidates.
     Single questions with real engagement (score >= SINGLETON_MIN_SCORE)
     compete too.
  4. One LLM pass over those candidates only (CURATE_MODEL, default
     gpt-4.1): drop thread-dependent, off-topic, vague and non-questions,
     write one clean client-facing question per group, tag theme, intent
     and competitors named.
  5. Merge groups whose clean questions came out the same, re-rank.
  6. Final review (one LLM call): rewrite questions that still point at an
     unseen item ("this supplement"), drop unfixable ones, fold in
     duplicates the embedding merge missed. Store the top --top as one run
     in client_questions (run_at). Older
     runs stay; the latest run is the current list (v_client_questions).

Cost: the embedding is local; the LLM sees ~150 groups per client - well
under $1 per client with gpt-4.1. Memory: embedding ~20k questions wants
more than the 1GB droplet has; run it locally.
"""
import argparse
import csv
import json
import math
import re
import os
from datetime import datetime, timezone

from dotenv import load_dotenv
from openai import OpenAI

from db import get_conn

load_dotenv()

CURATE_MODEL = os.getenv("CURATE_MODEL", "gpt-4.1")
GROUP_THRESHOLD = 0.75       # cosine similarity for "same question"
MERGE_THRESHOLD = 0.85       # clean questions this close after the LLM pass are merged
SINGLETON_MIN_SCORE = 10     # a lone question needs this many upvotes to compete
LLM_BATCH = 15
MAX_MEMBERS_SHOWN = 8

INTENTS = ["buying", "comparison", "problem", "how_to", "product_info", "other"]
REJECT_REASONS = ["thread_dependent", "off_topic", "too_vague", "not_a_question", "social"]

CURATE_SCHEMA = {
    "type": "object",
    "properties": {
        "results": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "id": {"type": "integer"},
                    "keep": {"type": "boolean"},
                    "reject_reason": {"type": ["string", "null"], "enum": REJECT_REASONS + [None]},
                    "question": {"type": ["string", "null"]},
                    "theme": {"type": ["string", "null"]},
                    "intent": {"type": ["string", "null"], "enum": INTENTS + [None]},
                    "competitors": {"type": "array", "items": {"type": "string"}},
                },
                "required": ["id", "keep", "reject_reason", "question", "theme", "intent", "competitors"],
                "additionalProperties": False,
            },
        },
    },
    "required": ["results"],
    "additionalProperties": False,
}

CURATE_PROMPT = """You curate customer questions for {client}, a brand whose customers we research on Reddit and YouTube. The list you help build is shown to the brand, so it must contain only real, useful questions their customers and prospects ask.

About the brand:
{about}

Each input is a GROUP of near-identical questions extracted from comments, with how many different people asked and the top upvote count. For each group decide:

keep = true only if the group, read as a whole, is a genuine question that
- makes sense to someone who never saw the original thread (reject "where did you get it?", "how has it held up?", "do you have a link?", "can you share a picture?", "what about pellets?" - reason thread_dependent), and
- relates to the brand's products, category, use cases, buying decisions, or competitors (reject unrelated topics - reason off_topic), and
- is specific enough to answer (reject "what do you recommend?" with no stated subject - reason too_vague), and
- is actually a question, not a statement, joke or rhetorical remark (reason not_a_question), and not social chatter ("where have you been?", "are you ok?" - reason social).
When unsure, keep = false.

If keep = true:
- question: ONE short question (at most ~15 words) in plain customer language - the thing most of the group is asking, the way a customer would type it into Google or ChatGPT. No "and"-joined double questions; pick the main one. It must stand alone: name the product type, and keep a competitor or product name if the group is about it. A request to a reviewer or creator ("can you review the X case?", "please test Y") becomes the customer question behind it ("Is the X case any good?"). Never point at an unseen item: no "the ring", "this case", "these boots", "it", "that one" - write the general product type ("a silicone ring", "a rugged phone case") or the named product. If you cannot say what the item is, keep = false (thread_dependent). Do not mention {client} unless the askers did. Do not invent details the group does not contain.
- theme: a 1-3 word lowercase product/topic area (e.g. "leather belts", "silicone rings", "phone cases").
- intent: buying (which to buy / is it worth it), comparison (X vs Y), problem (something went wrong / durability / fit issue), how_to (usage, care, sizing), product_info (what is it / made of / compatible with), other.
- competitors: other brands the group asks about, as the brand name in its usual spelling (e.g. "OtterBox", not "Otterbox" or "OtterBox Defender"); [] if none. Never include {client}, retailers, or people.
If keep = false: question, theme and intent are null, competitors is [].

Return exactly one result per input id."""


def _openai():
    return OpenAI(api_key=os.environ["OPENAI_API_KEY"], max_retries=6)


def load_questions(cur, client_id):
    cur.execute(
        """
        SELECT a.comment_id, a.question_text AS q, coalesce(rc.score, 0) AS score,
               coalesce(rc.reply_count, 0) AS replies, rc.author, rc.platform, rc.body
        FROM research_comment_analysis a
        JOIN research_comments rc ON rc.id = a.comment_id
        WHERE a.client_id = %s AND a.is_question AND a.question_text IS NOT NULL
        ORDER BY a.comment_id
        """,
        (client_id,),
    )
    return cur.fetchall()


def client_about(cur, client_id):
    """Short description of the brand for the curation prompt: its ICP /
    brand-voice docs if there are any, plus the communities and videos the
    research came from (which say what niche it is even with no docs)."""
    cur.execute(
        """
        SELECT context_type, content FROM client_contexts
        WHERE client_id = %s AND context_type IN ('icp', 'brand_voice')
        ORDER BY context_type, length(content)
        """,
        (client_id,),
    )
    docs = "\n".join(f"[{r['context_type']}] {r['content'].strip()}" for r in cur.fetchall())[:2000]
    cur.execute(
        """
        SELECT coalesce(container, title) AS t, count(*) AS n FROM research_sources
        WHERE client_id = %s GROUP BY 1 ORDER BY 2 DESC LIMIT 15
        """,
        (client_id,),
    )
    sources = ", ".join(r["t"] for r in cur.fetchall() if r["t"])
    return (docs + "\n" if docs else "") + f"Research came from: {sources}"


def _group_stats(rows, idx):
    rs = [rows[i] for i in idx]
    authors = {r["author"] for r in rs if r["author"]}
    askers = len(authors) + sum(1 for r in rs if not r["author"])
    engagement = sum(math.log1p(max(r["score"], 0)) + 0.5 * math.log1p(r["replies"]) for r in rs)
    return {
        "members": list(idx),
        "askers": askers,
        "mentions": len(rs),
        "total_score": sum(max(r["score"], 0) for r in rs),
        "top_score": max(r["score"] for r in rs),
        "engagement": engagement,
        "rank_score": 2 * askers + engagement,
    }


def group_questions(rows, threshold):
    from sentence_transformers import SentenceTransformer, util

    model = SentenceTransformer(os.getenv("EMBEDDING_MODEL", "all-MiniLM-L6-v2"))
    emb = model.encode([r["q"] for r in rows], batch_size=128, convert_to_tensor=True,
                       normalize_embeddings=True, show_progress_bar=False)
    communities = util.community_detection(emb, threshold=threshold, min_community_size=2,
                                           batch_size=1024)
    grouped = {i for c in communities for i in c}
    groups = [_group_stats(rows, c) for c in communities]
    groups += [_group_stats(rows, [i]) for i in range(len(rows))
               if i not in grouped and rows[i]["score"] >= SINGLETON_MIN_SCORE]
    groups.sort(key=lambda g: -g["rank_score"])
    return groups, model


def _shown_questions(rows, group):
    """Distinct member questions, most-upvoted first, for the LLM to read."""
    seen, out = set(), []
    for i in sorted(group["members"], key=lambda i: -rows[i]["score"]):
        key = rows[i]["q"].strip().lower()
        if key not in seen:
            seen.add(key)
            out.append(rows[i]["q"])
        if len(out) == MAX_MEMBERS_SHOWN:
            break
    return out


def curate(groups, rows, client_name, about):
    client = _openai()
    system = CURATE_PROMPT.format(client=client_name, about=about)
    tokens_in = tokens_out = 0
    for start in range(0, len(groups), LLM_BATCH):
        batch = groups[start:start + LLM_BATCH]
        payload = [{"id": start + k, "askers": g["askers"], "top_upvotes": g["top_score"],
                    "questions": _shown_questions(rows, g)} for k, g in enumerate(batch)]
        resp = client.chat.completions.create(
            model=CURATE_MODEL,
            temperature=0,
            seed=42,
            messages=[{"role": "system", "content": system},
                      {"role": "user", "content": json.dumps(payload, ensure_ascii=False)}],
            response_format={"type": "json_schema", "json_schema": {
                "name": "curated_questions", "schema": CURATE_SCHEMA, "strict": True}},
        )
        if resp.usage:
            tokens_in += resp.usage.prompt_tokens
            tokens_out += resp.usage.completion_tokens
        by_id = {r["id"]: r for r in json.loads(resp.choices[0].message.content)["results"]}
        for k, g in enumerate(batch):
            g["llm"] = by_id.get(start + k)   # None if the model skipped it: treated as rejected
        print(f"  curated {min(start + LLM_BATCH, len(groups))}/{len(groups)} groups", flush=True)
    return tokens_in, tokens_out


def merge_kept(kept, rows, model):
    """Two groups the LLM rewrote into the same question become one."""
    from sentence_transformers import util

    if len(kept) < 2:
        return kept
    emb = model.encode([g["llm"]["question"] for g in kept], convert_to_tensor=True,
                       normalize_embeddings=True, show_progress_bar=False)
    sims = util.cos_sim(emb, emb)
    merged, absorbed = [], set()
    for i, g in enumerate(kept):        # kept is rank-sorted: the stronger group survives
        if i in absorbed:
            continue
        members, competitors = list(g["members"]), list(g["llm"]["competitors"])
        for j in range(i + 1, len(kept)):
            if j not in absorbed and float(sims[i][j]) >= MERGE_THRESHOLD:
                absorbed.add(j)
                members += kept[j]["members"]
                competitors += kept[j]["llm"]["competitors"]
        new = _group_stats(rows, sorted(set(members)))
        seen = {}
        for c in competitors:
            seen.setdefault(c.strip().lower(), c.strip())
        new["llm"] = dict(g["llm"], competitors=list(seen.values()))
        merged.append(new)
    merged.sort(key=lambda g: -g["rank_score"])
    return merged


REVIEW_SCHEMA = {
    "type": "object",
    "properties": {
        "results": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "id": {"type": "integer"},
                    "action": {"type": "string", "enum": ["keep", "rewrite", "drop", "duplicate"]},
                    "question": {"type": ["string", "null"]},
                    "duplicate_of": {"type": ["integer", "null"]},
                },
                "required": ["id", "action", "question", "duplicate_of"],
                "additionalProperties": False,
            },
        },
    },
    "required": ["results"],
    "additionalProperties": False,
}

REVIEW_PROMPT = """You are doing the final review of a list of customer questions for {client} before it is shown to the brand. The list is ranked; lower id = stronger. Each item has its question and a few of the real comments behind it.

A question containing "this", "these", "that" or "those" in front of a product word (this supplement, these exercises, that tent) is NEVER keep: rewrite it with the real product type or name from the comments, or drop it if the comments do not say what it is.

For each item choose one action:
- keep: the question is fine as written.
- rewrite: the question points at something the reader cannot see ("this supplement", "this product", "these exercises", "the ring", "that tent", "you" meaning a creator) or is two questions joined with "and"/"or". Give the fixed question in `question`: name the general product type or the named product the comments are about, keep one main question, at most ~15 words, plain customer language. Do not invent details the comments do not contain.
- drop: it cannot be fixed - the comments never say what the item is, or it is not a real customer question.
- duplicate: it asks essentially the same thing as a STRONGER item (lower id) - someone answering that one would answer this one. Set duplicate_of to that item's id. Related but different questions (e.g. "how often should I do X?" vs "does X work?") are not duplicates.
question is only set for rewrite; duplicate_of only for duplicate; otherwise null. Return exactly one result per id."""


POINTER_RE = re.compile(r"\b(this|these|those)\s+(?!is\b|are\b|was\b|will\b|can\b|does\b|do\b)[a-z]+", re.I)


def review(final, rows, client_name):
    """Last pass over the finished list: fix questions that still point at
    an unseen item, drop the unfixable ones, fold in duplicates the
    embedding merge missed. One call per client."""
    payload = [{"id": k, "question": g["llm"]["question"],
                "comments": [(rows[i]["body"] or rows[i]["q"])[:300] for i in g["examples"]]}
               for k, g in enumerate(final)]
    resp = _openai().chat.completions.create(
        model=CURATE_MODEL,
        temperature=0,
        seed=42,
        messages=[{"role": "system", "content": REVIEW_PROMPT.format(client=client_name)},
                  {"role": "user", "content": json.dumps(payload, ensure_ascii=False)}],
        response_format={"type": "json_schema", "json_schema": {
            "name": "reviewed_questions", "schema": REVIEW_SCHEMA, "strict": True}},
    )
    usage = (resp.usage.prompt_tokens, resp.usage.completion_tokens) if resp.usage else (0, 0)
    by_id = {r["id"]: r for r in json.loads(resp.choices[0].message.content)["results"]}

    def target(k, depth=0):          # follow duplicate chains to the surviving item
        r = by_id.get(k)
        if r and r["action"] == "duplicate" and r["duplicate_of"] is not None \
                and 0 <= r["duplicate_of"] < k and depth < 10:
            return target(r["duplicate_of"], depth + 1)
        return k

    counts, extra = {}, {}
    for k, g in enumerate(final):
        r = by_id.get(k) or {"action": "keep"}
        action = r["action"]
        if action == "duplicate":
            t = target(k)
            if t == k:                   # bad pointer: keep it rather than lose it
                action = "keep"
            elif by_id.get(t, {}).get("action") == "drop":
                action = "drop"
            else:
                extra.setdefault(t, []).append(g)
        if action == "rewrite" and not r.get("question"):
            action = "keep"
        counts[action] = counts.get(action, 0) + 1
        g["review"] = action
        if action == "rewrite":
            g["llm"] = dict(g["llm"], question=r["question"].strip())

    out = []
    for k, g in enumerate(final):
        if g["review"] not in ("drop", "duplicate") and POINTER_RE.search(g["llm"]["question"]):
            g["review"] = "drop"               # still points at an unseen item: not client-ready
            counts["pointer_dropped"] = counts.get("pointer_dropped", 0) + 1
        if g["review"] in ("drop", "duplicate"):
            continue
        if k in extra:
            members, comps = list(g["members"]), list(g["llm"]["competitors"])
            for d in extra[k]:
                members += d["members"]
                comps += d["llm"]["competitors"]
            new = _group_stats(rows, sorted(set(members)))
            seen = {}
            for c in comps:
                seen.setdefault(c.strip().lower(), c.strip())
            new["llm"] = dict(g["llm"], competitors=list(seen.values()))
            g = new
        out.append(g)
    out.sort(key=lambda g: -g["rank_score"])
    return out, counts, usage


def pick_examples(group, rows, model, n=3):
    """The member comments that ask the final question most directly, so the
    example links show the question being asked: comment text (not the
    extracted question - older v1 rows include statements marked as
    questions) closest to the final question by embedding, a real '?' and
    upvotes as small bonuses."""
    from sentence_transformers import util

    members = group["members"]
    q = model.encode([group["llm"]["question"]], convert_to_tensor=True,
                     normalize_embeddings=True, show_progress_bar=False)
    bodies = model.encode([(rows[i]["body"] or rows[i]["q"])[:600] for i in members],
                          batch_size=64, convert_to_tensor=True,
                          normalize_embeddings=True, show_progress_bar=False)
    sims = util.cos_sim(q, bodies)[0].tolist()

    def key(t):
        i, sim = t
        return -(sim + 0.1 * ("?" in (rows[i]["body"] or "")) + 0.02 * math.log1p(max(rows[i]["score"], 0)))

    out, seen = [], set()
    for i, _ in sorted(zip(members, sims), key=key):
        k = (rows[i]["body"] or "").strip().lower()
        if k in seen:
            continue
        seen.add(k)
        out.append(i)
        if len(out) == n:
            break
    return out


def build(client_slug, top=50, candidates=150, threshold=GROUP_THRESHOLD, dry_run=False):
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("SELECT id, name FROM clients WHERE slug = %s", (client_slug,))
        client = cur.fetchone()
        if not client:
            raise ValueError(f"no client matching '{client_slug}'")
        rows = load_questions(cur, client["id"])
        about = client_about(cur, client["id"])
    if not rows:
        raise ValueError(f"{client_slug} has no analyzed questions - run analyze_comments.py first")

    print(f"{len(rows):,} questions; grouping...", flush=True)
    groups, model = group_questions(rows, threshold)
    pool = groups[:candidates]
    print(f"{len(groups):,} groups; curating the top {len(pool)} with {CURATE_MODEL}", flush=True)
    tokens_in, tokens_out = curate(pool, rows, client["name"], about)

    kept = [g for g in pool if g.get("llm") and g["llm"]["keep"] and g["llm"]["question"]]
    # review a few extra so the list stays full after drops / duplicates
    final = merge_kept(kept, rows, model)[:top + 15]
    for g in final:
        g["examples"] = pick_examples(g, rows, model)
    print(f"reviewing the final {len(final)} questions", flush=True)
    final, review_counts, (r_in, r_out) = review(final, rows, client["name"])
    tokens_in, tokens_out = tokens_in + r_in, tokens_out + r_out
    final = final[:top]
    rejected = {}
    for g in pool:
        reason = (g.get("llm") or {}).get("reject_reason") or ("skipped" if not g.get("llm") else None)
        if reason:
            rejected[reason] = rejected.get(reason, 0) + 1

    run_at = datetime.now(timezone.utc)
    items = []
    for rank, g in enumerate(final, 1):
        member_ids = [rows[i]["comment_id"] for i in g["members"]]
        if "examples" not in g:          # merged in review: pick for the combined group
            g["examples"] = pick_examples(g, rows, model)
        examples = [rows[i]["comment_id"] for i in g["examples"]]
        items.append({
            "rank": rank, "question": g["llm"]["question"], "theme": g["llm"]["theme"],
            "intent": g["llm"]["intent"], "competitors": g["llm"]["competitors"],
            "askers": g["askers"], "mentions": g["mentions"], "total_score": g["total_score"],
            "platforms": sorted({rows[i]["platform"] for i in g["members"]}),
            "example_comment_ids": examples, "member_comment_ids": member_ids,
        })

    if not dry_run and items:
        with get_conn() as conn, conn.cursor() as cur:
            for it in items:
                cur.execute(
                    """
                    INSERT INTO client_questions
                        (client_id, run_at, rank, question, theme, intent, competitors,
                         askers, mentions, total_score, platforms,
                         example_comment_ids, member_comment_ids, model)
                    VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s, %s::jsonb, %s, %s, %s)
                    """,
                    (client["id"], run_at, it["rank"], it["question"], it["theme"], it["intent"],
                     json.dumps(it["competitors"]), it["askers"], it["mentions"], it["total_score"],
                     json.dumps(it["platforms"]), it["example_comment_ids"],
                     it["member_comment_ids"], CURATE_MODEL),
                )

    return {
        "client": client["name"], "client_slug": client_slug, "run_at": run_at.isoformat(),
        "questions_in": len(rows), "groups": len(groups), "curated": len(pool),
        "kept": len(kept), "final": len(final), "rejected": rejected, "review": review_counts,
        "model": CURATE_MODEL, "tokens_in": tokens_in, "tokens_out": tokens_out,
        "saved": not dry_run, "items": items,
    }


def examples_for(comment_ids):
    """Comment text + link for example comments, for reports/exports."""
    if not comment_ids:
        return {}
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT rc.id, rc.body, rc.score, rc.platform, s.url, s.title, rc.external_id,
                   rc.raw->>'permalink' AS permalink
            FROM research_comments rc JOIN research_sources s ON s.id = rc.source_id
            WHERE rc.id = ANY(%s)
            """,
            (list(comment_ids),),
        )
        out = {}
        for r in cur.fetchall():
            if r["platform"] == "reddit" and r["permalink"]:
                link = r["permalink"] if r["permalink"].startswith("http") else "https://www.reddit.com" + r["permalink"]
            elif r["platform"] == "youtube" and r["url"]:
                link = f"{r['url']}{'&' if '?' in r['url'] else '?'}lc={r['external_id']}"
            else:
                link = r["url"]
            out[r["id"]] = {"text": r["body"], "score": r["score"], "platform": r["platform"],
                            "link": link, "source_title": r["title"]}
        return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--client", required=True, help="client slug")
    ap.add_argument("--top", type=int, default=50, help="questions in the final list (default 50)")
    ap.add_argument("--candidates", type=int, default=150, help="groups sent to the LLM (default 150)")
    ap.add_argument("--threshold", type=float, default=GROUP_THRESHOLD, help="grouping similarity, 0-1")
    ap.add_argument("--dry-run", action="store_true", help="build and print, don't write to the DB")
    ap.add_argument("--csv", help="also write the list, with example comments, to this CSV file")
    args = ap.parse_args()

    result = build(args.client, top=args.top, candidates=args.candidates,
                   threshold=args.threshold, dry_run=args.dry_run)

    if args.csv:
        ex = examples_for({c for it in result["items"] for c in it["example_comment_ids"]})
        with open(args.csv, "w", newline="", encoding="utf-8-sig") as f:
            w = csv.writer(f)
            w.writerow(["rank", "question", "theme", "intent", "competitors", "people_asking",
                        "mentions", "total_upvotes", "platforms",
                        "example_1", "link_1", "example_2", "link_2", "example_3", "link_3"])
            for it in result["items"]:
                cells = []
                for cid in it["example_comment_ids"]:
                    e = ex.get(cid, {})
                    cells += [(e.get("text") or "")[:500], e.get("link") or ""]
                cells += [""] * (6 - len(cells))
                w.writerow([it["rank"], it["question"], it["theme"], it["intent"],
                            ", ".join(it["competitors"]), it["askers"], it["mentions"],
                            it["total_score"], ", ".join(it["platforms"])] + cells)

    summary = {k: v for k, v in result.items() if k != "items"}
    print(json.dumps(summary, indent=2))
    for it in result["items"]:
        comp = f"  [vs {', '.join(it['competitors'])}]" if it["competitors"] else ""
        print(f"{it['rank']:>3}. ({it['askers']} asking, {it['total_score']} upvotes, {it['intent']}, "
              f"{it['theme']}) {it['question']}{comp}")


if __name__ == "__main__":
    main()
