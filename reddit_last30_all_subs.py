# #!/usr/bin/env python3
# """
# reddit_last30_all_subs.py
# -------------------------------------
# Fetches:
#     ✔ All subreddit names (100K+)
#     ✔ Posts from last 30 days from each subreddit
# Outputs:
#     JSON-lines file: all_subreddits_30days.jsonl
# """

# import os
# import asyncio
# import aiohttp
# import asyncpraw
# from datetime import datetime, timedelta
# import json
# import time

# OUTFILE = "all_subreddits_30days.jsonl"


# async def get_all_subreddits(reddit):
#     print("[STEP 1] Fetching ALL subreddit names...")

#     subs = set()
#     tasks = []

#     async def fetch_letter(letter):
#         try:
#             async for sr in reddit.subreddits.search(letter, limit=None):
#                 subs.add(sr.display_name)
#         except Exception as e:
#             print(f"Error letter {letter}: {e}")

#     letters = "abcdefghijklmnopqrstuvwxyz0123456789"
#     for c in letters:
#         tasks.append(asyncio.create_task(fetch_letter(c)))

#     await asyncio.gather(*tasks)

#     subs = sorted(subs)
#     print(f"[DONE] Found {len(subs)} subreddits total.")
#     return subs


# async def fetch_last30_from_subreddit(reddit, sub):
#     now = datetime.utcnow()
#     cutoff = now - timedelta(days=30)
#     collected = []

#     try:
#         subreddit = await reddit.subreddit(sub)

#         async for post in subreddit.new(limit=None):
#             created = datetime.utcfromtimestamp(post.created_utc)
#             if created < cutoff:
#                 break

#             collected.append({
#                 "subreddit": sub,
#                 "id": post.id,
#                 "title": post.title,
#                 "author": str(post.author) if post.author else None,
#                 "created_utc": post.created_utc,
#                 "score": post.score,
#                 "url": post.url,
#                 "num_comments": post.num_comments
#             })

#         return collected

#     except Exception as e:
#         print(f"[ERROR] r/{sub} → {e}")
#         return []


# async def main():
#     print("[INIT] Starting Reddit last-30-day collector...")

#     reddit = asyncpraw.Reddit(
#         client_id=os.getenv("REDDIT_CLIENT_ID"),
#         client_secret=os.getenv("REDDIT_CLIENT_SECRET"),
#         username=os.getenv("REDDIT_USERNAME"),
#         password=os.getenv("REDDIT_PASSWORD"),
#         user_agent="Reddit-Last30-FullScraper/1.0",
#     )

#     # 1️⃣ Get ALL subreddits (100K+)
#     subs = await get_all_subreddits(reddit)

#     print(f"[STEP 2] Fetching last 30 days from each of the {len(subs)} subreddits...")

#     with open(OUTFILE, "w") as f:
#         # Process 1 subreddit at a time (Reddit rate limit safe)
#         for i, sub in enumerate(subs, start=1):
#             print(f"[{i}/{len(subs)}] r/{sub}")

#             posts = await fetch_last30_from_subreddit(reddit, sub)

#             for p in posts:
#                 f.write(json.dumps(p) + "\n")

#             await asyncio.sleep(1)  # small delay to avoid rate limit

#     print(f"[DONE] Data written to {OUTFILE}")


# if __name__ == "__main__":
#     asyncio.run(main())

#!/usr/bin/env python3
"""
reddit_last30_all_subs_with_comments.py
-------------------------------------
Fetches:
    ✔ All subreddit names (100K+)
    ✔ ALL posts from last 30 days from each subreddit
    ✔ ALL comments inside each post (recursive)
Outputs:
    JSON-lines file: all_subreddits_30days_with_comments.jsonl
"""

import os
import asyncio
import aiohttp
import asyncpraw
from datetime import datetime, timedelta
import json
import time

OUTFILE = "all_subreddits_30days_with_comments.jsonl"


async def get_all_subreddits(reddit):
    print("[STEP 1] Fetching ALL subreddit names...")

    subs = set()
    tasks = []

    async def fetch_letter(letter):
        try:
            async for sr in reddit.subreddits.search(letter, limit=None):
                subs.add(sr.display_name)
        except Exception as e:
            print(f"Error letter {letter}: {e}")

    letters = "abcdefghijklmnopqrstuvwxyz0123456789"

    for c in letters:
        tasks.append(asyncio.create_task(fetch_letter(c)))

    await asyncio.gather(*tasks)

    subs = sorted(subs)
    print(f"[DONE] Found {len(subs)} subreddits total.")
    return subs


async def fetch_comments(post):
    """Fetch all comments for a post recursively."""
    try:
        await post.load()

        # Replace MoreComments objects (expand full thread)
        await post.comments.replace_more(limit=None)

        comment_list = []

        def extract(comment):
            comment_list.append({
                "id": comment.id,
                "parent_id": comment.parent_id,
                "body": comment.body,
                "author": str(comment.author) if comment.author else None,
                "score": comment.score,
                "created_utc": comment.created_utc,
            })
            for reply in comment.replies:
                extract(reply)

        for c in post.comments:
            extract(c)

        return comment_list

    except Exception as e:
        return []


async def fetch_last30_from_subreddit(reddit, sub):
    now = datetime.utcnow()
    cutoff = now - timedelta(days=30)
    collected = []

    try:
        subreddit = await reddit.subreddit(sub)

        async for post in subreddit.new(limit=None):
            created = datetime.utcfromtimestamp(post.created_utc)
            if created < cutoff:
                break

            # Fetch comments for the post
            comments = await fetch_comments(post)

            collected.append({
                "subreddit": sub,
                "id": post.id,
                "title": post.title,
                "author": str(post.author) if post.author else None,
                "created_utc": post.created_utc,
                "score": post.score,
                "url": post.url,
                "num_comments": post.num_comments,
                "selftext": post.selftext,
                "comments": comments,
            })

        return collected

    except Exception as e:
        print(f"[ERROR] r/{sub} → {e}")
        return []


async def main():
    print("[INIT] Starting Reddit 30-day full scraper (POSTS + COMMENTS)...")

    reddit = asyncpraw.Reddit(
        client_id=os.getenv("REDDIT_CLIENT_ID"),
        client_secret=os.getenv("REDDIT_CLIENT_SECRET"),
        username=os.getenv("REDDIT_USERNAME"),
        password=os.getenv("REDDIT_PASSWORD"),
        user_agent="Reddit-Last30-FullScraper/1.0",
    )

    # 1️⃣ Get ALL subreddits (100K+)
    subs = await get_all_subreddits(reddit)

    print(f"[STEP 2] Fetching FULL last 30 days from {len(subs)} subreddits...")

    with open(OUTFILE, "w") as f:
        for i, sub in enumerate(subs, start=1):
            print(f"[{i}/{len(subs)}] r/{sub}")

            posts = await fetch_last30_from_subreddit(reddit, sub)

            for p in posts:
                f.write(json.dumps(p) + "\n")

            await asyncio.sleep(1)  # avoid rate limit

    print(f"[DONE] Output saved → {OUTFILE}")


if __name__ == "__main__":
    asyncio.run(main())
