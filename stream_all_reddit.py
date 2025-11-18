#!/usr/bin/env python3
"""
stream_all_reddit.py - Global Reddit Streaming Bot

Streams EVERYTHING from Reddit in real-time:
✅ ALL new posts from r/all (every post across Reddit)
✅ ALL new comments from r/all (every comment across Reddit)
✅ Real-time collection (24/7)
✅ Robust rate limit handling
✅ Automatic retry and error recovery
✅ Saves data periodically
"""

import os
import json
import asyncio
import aiohttp
import asyncpraw
from asyncprawcore import Requestor
from asyncprawcore.exceptions import ResponseException, RequestException
from datetime import datetime
import random
import logging
from typing import Optional, Dict, Any, List
import time
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# Configuration
RATE_LIMIT_STOP = 50
RATE_LIMIT_SLOW = 100
RETRY_429_WAIT = 60
SAVE_INTERVAL_POSTS = 50  # Save every 50 posts
SAVE_INTERVAL_COMMENTS = 100  # Save every 100 comments

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[
        logging.FileHandler('stream_all_reddit.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


class RateLimitManager:
    """Advanced rate limit management"""
    
    def __init__(self):
        self.lock = asyncio.Lock()
        self.last_remaining: Optional[float] = None
        self.last_reset: Optional[float] = None
        self.last_check_time: float = time.time()
        self.consecutive_429s: int = 0
        self.requests_made: int = 0
        
    async def update(self, remaining: float, reset: float):
        async with self.lock:
            self.last_remaining = remaining
            self.last_reset = reset
            self.last_check_time = time.time()
            self.requests_made += 1
            
            if self.requests_made % 200 == 0:
                logger.info(
                    f"[RATE STATS] Requests: {self.requests_made}, "
                    f"Remaining: {remaining}, Resets in: {reset}s"
                )
    
    async def should_wait(self) -> tuple[bool, float]:
        async with self.lock:
            if self.last_remaining is None:
                return False, 0
            
            if self.last_remaining <= RATE_LIMIT_STOP:
                wait_time = (self.last_reset or 60) + 10
                logger.warning(
                    f"[RATE LIMIT PAUSE] Remaining={self.last_remaining}. "
                    f"Waiting {wait_time}s"
                )
                return True, wait_time
            
            return False, 0
    
    async def get_delay(self) -> float:
        async with self.lock:
            if self.last_remaining is None:
                return random.uniform(0.5, 1.5)
            
            if self.last_remaining <= RATE_LIMIT_SLOW:
                return random.uniform(3, 5)
            elif self.last_remaining <= 200:
                return random.uniform(1, 2)
            
            return random.uniform(0.5, 1.5)
    
    async def handle_429(self):
        async with self.lock:
            self.consecutive_429s += 1
            wait_time = min(RETRY_429_WAIT * (2 ** (self.consecutive_429s - 1)), 600)
            logger.error(
                f"[429 ERROR] Rate limited! Attempt #{self.consecutive_429s}. "
                f"Waiting {wait_time}s"
            )
            return wait_time
    
    async def reset_429_counter(self):
        async with self.lock:
            if self.consecutive_429s > 0:
                logger.info(f"[RECOVERY] Recovered from {self.consecutive_429s} 429 errors")
                self.consecutive_429s = 0


class TrackingRequestor(Requestor):
    """Custom requestor that tracks rate limits"""
    
    def __init__(self, rate_manager: RateLimitManager, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.rate_manager = rate_manager
    
    async def request(self, *args, **kwargs):
        response = await super().request(*args, **kwargs)
        headers = response.headers
        
        if "x-ratelimit-remaining" in headers:
            remaining = float(headers.get("x-ratelimit-remaining", 0))
            reset = float(headers.get("x-ratelimit-reset", 0))
            await self.rate_manager.update(remaining, reset)
        
        return response


def save_data(data_type: str, data: Dict[str, Any]):
    """Save data to JSON file"""
    filename = f"all_reddit_{data_type}.json"
    try:
        with open(filename, "w") as f:
            json.dump(data, f, indent=2)
        
        if data_type == "posts":
            count = len(data.get('items', []))
            logger.info(f"[SAVE POSTS] {count} posts → {filename}")
        else:
            count = len(data.get('items', []))
            logger.info(f"[SAVE COMMENTS] {count} comments → {filename}")
    
    except Exception as e:
        logger.error(f"[SAVE ERROR] {data_type}: {e}")


def load_existing_data(data_type: str) -> Dict[str, Any]:
    """Load existing data from file if it exists"""
    filename = f"all_reddit_{data_type}.json"
    if os.path.exists(filename):
        try:
            with open(filename, 'r') as f:
                data = json.load(f)
            logger.info(f"[LOAD] Loaded existing {data_type} from {filename}")
            return data
        except Exception as e:
            logger.error(f"[LOAD ERROR] {data_type}: {e}")
    
    return {
        "source": "r/all",
        "type": data_type,
        "stream_started": datetime.utcnow().isoformat(),
        "items": [],
        "stats": {
            "total_collected": 0,
            "errors": 0,
            "429_errors": 0
        }
    }


def extract_media(submission) -> List[str]:
    """Extract media URLs"""
    urls = []
    try:
        if hasattr(submission, "url") and submission.url:
            urls.append(submission.url)
        if getattr(submission, "media", None):
            media = submission.media
            if isinstance(media, dict):
                for v in media.values():
                    if isinstance(v, dict) and "url" in v:
                        urls.append(v["url"])
    except:
        pass
    return list(set(urls))


async def stream_all_posts(reddit, rate_manager: RateLimitManager):
    """Stream ALL new posts from entire Reddit (r/all)"""
    logger.info("[STREAM ALL POSTS] Starting global post stream from r/all")
    
    try:
        all_subreddit = await reddit.subreddit("all")
    except Exception as e:
        logger.error(f"[ERROR] Cannot access r/all: {e}")
        return
    
    data = load_existing_data("posts")
    consecutive_errors = 0
    max_consecutive_errors = 20
    
    while True:  # Infinite loop
        try:
            async for post in all_subreddit.stream.submissions(skip_existing=True, pause_after=5):
                if post is None:
                    await asyncio.sleep(1)
                    continue
                
                # Check rate limits
                should_wait, wait_time = await rate_manager.should_wait()
                if should_wait:
                    await asyncio.sleep(wait_time)
                
                try:
                    media_urls = extract_media(post)
                    
                    post_data = {
                        "id": post.id,
                        "subreddit": str(post.subreddit),
                        "title": post.title,
                        "author": str(post.author) if post.author else "[deleted]",
                        "score": post.score,
                        "upvote_ratio": getattr(post, 'upvote_ratio', None),
                        "created_utc": post.created_utc,
                        "created_datetime": datetime.utcfromtimestamp(post.created_utc).isoformat(),
                        "url": post.url,
                        "permalink": f"https://reddit.com{post.permalink}",
                        "num_comments": post.num_comments,
                        "media_urls": media_urls,
                        "selftext": post.selftext[:300] if post.selftext else "",
                        "is_video": getattr(post, 'is_video', False),
                        "link_flair_text": post.link_flair_text,
                        "collected_at": datetime.utcnow().isoformat()
                    }
                    
                    data["items"].append(post_data)
                    data["stats"]["total_collected"] += 1
                    consecutive_errors = 0
                    
                    await rate_manager.reset_429_counter()
                    
                    logger.info(
                        f"[POST] r/{post.subreddit}: {post.title[:50]}... "
                        f"(Total: {data['stats']['total_collected']})"
                    )
                    
                    # Save periodically
                    if data["stats"]["total_collected"] % SAVE_INTERVAL_POSTS == 0:
                        save_data("posts", data)
                    
                except ResponseException as e:
                    if hasattr(e, 'response') and e.response.status == 429:
                        data["stats"]["429_errors"] += 1
                        wait_time = await rate_manager.handle_429()
                        await asyncio.sleep(wait_time)
                        continue
                    else:
                        logger.error(f"[POST ERROR] {e}")
                        data["stats"]["errors"] += 1
                        consecutive_errors += 1
                
                except Exception as e:
                    logger.error(f"[POST ERROR] {type(e).__name__}: {e}")
                    data["stats"]["errors"] += 1
                    consecutive_errors += 1
                
                if consecutive_errors >= max_consecutive_errors:
                    logger.error("[STREAM RESTART] Posts - Too many errors, restarting...")
                    save_data("posts", data)
                    await asyncio.sleep(60)
                    consecutive_errors = 0
                    break
                
                delay = await rate_manager.get_delay()
                await asyncio.sleep(delay)
        
        except Exception as e:
            logger.error(f"[STREAM FATAL] Posts: {type(e).__name__}: {e}")
            data["stats"]["errors"] += 1
            save_data("posts", data)
            await asyncio.sleep(60)


async def stream_all_comments(reddit, rate_manager: RateLimitManager):
    """Stream ALL new comments from entire Reddit (r/all)"""
    logger.info("[STREAM ALL COMMENTS] Starting global comment stream from r/all")
    
    try:
        all_subreddit = await reddit.subreddit("all")
    except Exception as e:
        logger.error(f"[ERROR] Cannot access r/all: {e}")
        return
    
    data = load_existing_data("comments")
    consecutive_errors = 0
    max_consecutive_errors = 20
    
    while True:  # Infinite loop
        try:
            async for comment in all_subreddit.stream.comments(skip_existing=True, pause_after=5):
                if comment is None:
                    await asyncio.sleep(1)
                    continue
                
                # Check rate limits
                should_wait, wait_time = await rate_manager.should_wait()
                if should_wait:
                    await asyncio.sleep(wait_time)
                
                try:
                    comment_data = {
                        "id": comment.id,
                        "subreddit": str(comment.subreddit),
                        "submission_id": comment.submission.id if hasattr(comment, 'submission') else None,
                        "author": str(comment.author) if comment.author else "[deleted]",
                        "body": comment.body[:300] if comment.body else "",
                        "score": comment.score,
                        "created_utc": comment.created_utc,
                        "created_datetime": datetime.utcfromtimestamp(comment.created_utc).isoformat(),
                        "parent_id": comment.parent_id if hasattr(comment, 'parent_id') else None,
                        "permalink": f"https://reddit.com{comment.permalink}" if hasattr(comment, 'permalink') else None,
                        "is_submitter": getattr(comment, 'is_submitter', False),
                        "collected_at": datetime.utcnow().isoformat()
                    }
                    
                    data["items"].append(comment_data)
                    data["stats"]["total_collected"] += 1
                    consecutive_errors = 0
                    
                    await rate_manager.reset_429_counter()
                    
                    if data["stats"]["total_collected"] % 100 == 0:
                        logger.info(
                            f"[COMMENT MILESTONE] Total comments: {data['stats']['total_collected']}"
                        )
                    
                    # Save periodically
                    if data["stats"]["total_collected"] % SAVE_INTERVAL_COMMENTS == 0:
                        save_data("comments", data)
                    
                except ResponseException as e:
                    if hasattr(e, 'response') and e.response.status == 429:
                        data["stats"]["429_errors"] += 1
                        wait_time = await rate_manager.handle_429()
                        await asyncio.sleep(wait_time)
                        continue
                    else:
                        logger.error(f"[COMMENT ERROR] {e}")
                        data["stats"]["errors"] += 1
                        consecutive_errors += 1
                
                except Exception as e:
                    logger.error(f"[COMMENT ERROR] {type(e).__name__}: {e}")
                    data["stats"]["errors"] += 1
                    consecutive_errors += 1
                
                if consecutive_errors >= max_consecutive_errors:
                    logger.error("[STREAM RESTART] Comments - Too many errors, restarting...")
                    save_data("comments", data)
                    await asyncio.sleep(60)
                    consecutive_errors = 0
                    break
                
                delay = await rate_manager.get_delay()
                await asyncio.sleep(delay)
        
        except Exception as e:
            logger.error(f"[STREAM FATAL] Comments: {type(e).__name__}: {e}")
            data["stats"]["errors"] += 1
            save_data("comments", data)
            await asyncio.sleep(60)


async def main():
    """Main entry point - streams everything from Reddit"""
    logger.info("=" * 80)
    logger.info("GLOBAL REDDIT STREAMING BOT - COLLECTING EVERYTHING")
    logger.info("=" * 80)
    logger.info("[MODE] Streaming from r/all (ALL posts + ALL comments)")
    logger.info("[SCOPE] Every new post and comment across entire Reddit")
    logger.info("=" * 80)
    
    # Setup session
    timeout = aiohttp.ClientTimeout(total=120)
    conn = aiohttp.TCPConnector(ssl=False, limit=100)
    session = aiohttp.ClientSession(timeout=timeout, connector=conn)
    
    # Initialize rate limit manager
    rate_manager = RateLimitManager()
    
    # Setup Reddit client with tracking requestor
    requestor = TrackingRequestor(
        rate_manager,
        session=session,
        user_agent="GlobalRedditStream/1.0"
    )
    
    # Get credentials from .env
    client_id = os.getenv("client_id", "DaeZrq2tW8sHxmD5FB6_lA")
    client_secret = os.getenv("client_secret", "l_J1iqsH_zIlPGZicVAKBkAByEetnw")
    username = os.getenv("username", "BeautifulNew30")
    password = os.getenv("password", "T@02o24!")
    
    reddit = asyncpraw.Reddit(
        client_id=client_id,
        client_secret=client_secret,
        username=username,
        password=password,
        user_agent="GlobalRedditStream/1.0",
        requestor_class=lambda *a, **kw: requestor,
    )
    
    logger.info(f"[AUTH] Using Reddit account: {username}")
    logger.info("[STATUS] Starting infinite streaming...")
    logger.info("[INFO] Data saved to:")
    logger.info("  - all_reddit_posts.json (all new posts)")
    logger.info("  - all_reddit_comments.json (all new comments)")
    logger.info("[INFO] Press Ctrl+C to stop")
    logger.info("=" * 80)
    
    try:
        # Create tasks for posts and comments from r/all
        post_task = asyncio.create_task(stream_all_posts(reddit, rate_manager))
        comment_task = asyncio.create_task(stream_all_comments(reddit, rate_manager))
        
        # Run both concurrently (will run forever)
        await asyncio.gather(post_task, comment_task, return_exceptions=True)
    
    except KeyboardInterrupt:
        logger.info("[SHUTDOWN] Received interrupt, shutting down gracefully...")
    except Exception as e:
        logger.error(f"[FATAL ERROR] {type(e).__name__}: {e}")
    finally:
        logger.info("[SHUTDOWN] Saving final data...")
        await reddit.close()
        await session.close()
        logger.info("[SHUTDOWN] Complete. Goodbye!")


if __name__ == "__main__":
    asyncio.run(main())
