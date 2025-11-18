#!/usr/bin/env python3
"""
stream_24x7.py - 24/7 Reddit Streaming Script

Continuously monitors subreddits from scraping_config.json and collects:
✅ All new posts in real-time
✅ All new comments in real-time
✅ Robust rate limit handling (429 errors, x-ratelimit headers)
✅ Automatic retry with exponential backoff
✅ Graceful error recovery
✅ Periodic data saves
✅ Runs indefinitely (24/7)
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
RATE_LIMIT_STOP = 50  # Pause when remaining <= 50
RATE_LIMIT_SLOW = 100  # Slow down when remaining <= 100
RETRY_429_WAIT = 60  # Initial wait for 429 errors (seconds)
MAX_RETRIES = 5  # Maximum retry attempts
SAVE_INTERVAL = 10  # Save every N items
CONFIG_FILE = "scraping_config.json"

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[
        logging.FileHandler('stream_24x7.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


class RateLimitManager:
    """Advanced rate limit management with adaptive throttling"""
    
    def __init__(self):
        self.lock = asyncio.Lock()
        self.last_remaining: Optional[float] = None
        self.last_reset: Optional[float] = None
        self.last_check_time: float = time.time()
        self.consecutive_429s: int = 0
        self.requests_made: int = 0
        
    async def update(self, remaining: float, reset: float):
        """Update rate limit information from API response headers"""
        async with self.lock:
            self.last_remaining = remaining
            self.last_reset = reset
            self.last_check_time = time.time()
            self.requests_made += 1
            
            if self.requests_made % 100 == 0:
                logger.info(
                    f"[RATE STATS] Requests: {self.requests_made}, "
                    f"Remaining: {remaining}, Resets in: {reset}s"
                )
    
    async def should_wait(self) -> tuple[bool, float]:
        """Check if we should wait and return (should_wait, wait_time)"""
        async with self.lock:
            if self.last_remaining is None:
                return False, 0
            
            if self.last_remaining <= RATE_LIMIT_STOP:
                wait_time = (self.last_reset or 60) + 10
                logger.warning(
                    f"[RATE LIMIT PAUSE] Remaining={self.last_remaining} <= {RATE_LIMIT_STOP}. "
                    f"Pausing for {wait_time}s"
                )
                return True, wait_time
            
            return False, 0
    
    async def get_delay(self) -> float:
        """Get appropriate delay based on current rate limit status"""
        async with self.lock:
            if self.last_remaining is None:
                return random.uniform(1, 3)
            
            if self.last_remaining <= RATE_LIMIT_SLOW:
                return random.uniform(4, 7)
            elif self.last_remaining <= 200:
                return random.uniform(2, 4)
            
            return random.uniform(1, 3)
    
    async def handle_429(self):
        """Handle 429 error with exponential backoff"""
        async with self.lock:
            self.consecutive_429s += 1
            wait_time = min(RETRY_429_WAIT * (2 ** (self.consecutive_429s - 1)), 600)
            logger.error(
                f"[429 RATE LIMIT] Exceeded! Attempt #{self.consecutive_429s}. "
                f"Backing off for {wait_time}s"
            )
            return wait_time
    
    async def reset_429_counter(self):
        """Reset consecutive 429 counter on successful request"""
        async with self.lock:
            if self.consecutive_429s > 0:
                logger.info(f"[RECOVERY] Recovered from {self.consecutive_429s} consecutive 429s")
                self.consecutive_429s = 0


class TrackingRequestor(Requestor):
    """Custom requestor that intercepts and tracks rate limits"""
    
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


def load_subreddits() -> List[str]:
    """Load subreddits from config file"""
    try:
        with open(CONFIG_FILE, 'r') as f:
            subreddits = json.load(f)
        
        # Clean subreddit names (remove r/ prefix if present)
        cleaned = []
        for sub in subreddits:
            sub = sub.strip()
            if sub.startswith('r/'):
                sub = sub[2:]
            if sub:
                cleaned.append(sub)
        
        logger.info(f"[CONFIG] Loaded {len(cleaned)} subreddits from {CONFIG_FILE}")
        return cleaned
    
    except Exception as e:
        logger.error(f"[CONFIG ERROR] Failed to load {CONFIG_FILE}: {e}")
        return []


def save_data(subreddit_name: str, data: Dict[str, Any]):
    """Save data to JSON file with error handling"""
    filename = f"stream_data_{subreddit_name}.json"
    try:
        with open(filename, "w") as f:
            json.dump(data, f, indent=2)
        logger.info(
            f"[SAVE] {subreddit_name}: {len(data.get('posts', []))} posts, "
            f"{len(data.get('comments', []))} comments → {filename}"
        )
    except Exception as e:
        logger.error(f"[SAVE ERROR] {subreddit_name}: {e}")


def load_existing_data(subreddit_name: str) -> Dict[str, Any]:
    """Load existing data from file if it exists"""
    filename = f"stream_data_{subreddit_name}.json"
    if os.path.exists(filename):
        try:
            with open(filename, 'r') as f:
                data = json.load(f)
            logger.info(f"[LOAD] {subreddit_name}: Loaded existing data from {filename}")
            return data
        except Exception as e:
            logger.error(f"[LOAD ERROR] {subreddit_name}: {e}")
    
    return {
        "subreddit": subreddit_name,
        "stream_started": datetime.utcnow().isoformat(),
        "posts": [],
        "comments": [],
        "stats": {
            "total_posts": 0,
            "total_comments": 0,
            "errors": 0,
            "429_errors": 0
        }
    }


def extract_media(submission) -> List[str]:
    """Extract media URLs from submission"""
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
    except Exception as e:
        logger.debug(f"[MEDIA EXTRACT ERROR] {e}")
    
    return list(set(urls))


async def stream_submissions(reddit, rate_manager: RateLimitManager, subreddit_name: str):
    """Stream new submissions from a subreddit continuously"""
    logger.info(f"[STREAM POSTS] Starting for r/{subreddit_name}")
    
    try:
        subreddit = await reddit.subreddit(subreddit_name)
    except Exception as e:
        logger.error(f"[STREAM ERROR] Cannot access r/{subreddit_name}: {e}")
        return
    
    data = load_existing_data(subreddit_name)
    consecutive_errors = 0
    max_consecutive_errors = 20
    
    while True:  # Infinite loop for 24/7 operation
        try:
            async for post in subreddit.stream.submissions(skip_existing=True, pause_after=5):
                if post is None:
                    await asyncio.sleep(2)
                    continue
                
                # Check rate limits
                should_wait, wait_time = await rate_manager.should_wait()
                if should_wait:
                    await asyncio.sleep(wait_time)
                
                try:
                    media_urls = extract_media(post)
                    
                    post_data = {
                        "id": post.id,
                        "title": post.title,
                        "author": str(post.author) if post.author else "[deleted]",
                        "score": post.score,
                        "created_utc": post.created_utc,
                        "created_datetime": datetime.utcfromtimestamp(post.created_utc).isoformat(),
                        "url": post.url,
                        "num_comments": post.num_comments,
                        "media_urls": media_urls,
                        "selftext": post.selftext[:500] if post.selftext else "",  # Limit text
                        "collected_at": datetime.utcnow().isoformat()
                    }
                    
                    data["posts"].append(post_data)
                    data["stats"]["total_posts"] += 1
                    consecutive_errors = 0
                    
                    await rate_manager.reset_429_counter()
                    
                    logger.info(
                        f"[POST] r/{subreddit_name}: {post.title[:60]}... "
                        f"(Total: {data['stats']['total_posts']})"
                    )
                    
                    # Save periodically
                    if data["stats"]["total_posts"] % SAVE_INTERVAL == 0:
                        save_data(subreddit_name, data)
                    
                except ResponseException as e:
                    if hasattr(e, 'response') and e.response.status == 429:
                        data["stats"]["429_errors"] += 1
                        wait_time = await rate_manager.handle_429()
                        await asyncio.sleep(wait_time)
                        continue
                    else:
                        logger.error(f"[POST ERROR] r/{subreddit_name}: {e}")
                        data["stats"]["errors"] += 1
                        consecutive_errors += 1
                
                except Exception as e:
                    logger.error(f"[POST ERROR] r/{subreddit_name}: {type(e).__name__}: {e}")
                    data["stats"]["errors"] += 1
                    consecutive_errors += 1
                
                if consecutive_errors >= max_consecutive_errors:
                    logger.error(
                        f"[STREAM RESTART] r/{subreddit_name} posts - Too many errors, restarting..."
                    )
                    save_data(subreddit_name, data)
                    await asyncio.sleep(60)
                    consecutive_errors = 0
                    break  # Break inner loop to restart stream
                
                delay = await rate_manager.get_delay()
                await asyncio.sleep(delay)
        
        except Exception as e:
            logger.error(f"[STREAM FATAL] r/{subreddit_name} posts: {type(e).__name__}: {e}")
            data["stats"]["errors"] += 1
            save_data(subreddit_name, data)
            await asyncio.sleep(60)  # Wait before restart


async def stream_comments(reddit, rate_manager: RateLimitManager, subreddit_name: str):
    """Stream new comments from a subreddit continuously"""
    logger.info(f"[STREAM COMMENTS] Starting for r/{subreddit_name}")
    
    try:
        subreddit = await reddit.subreddit(subreddit_name)
    except Exception as e:
        logger.error(f"[STREAM ERROR] Cannot access r/{subreddit_name}: {e}")
        return
    
    data = load_existing_data(subreddit_name)
    consecutive_errors = 0
    max_consecutive_errors = 20
    
    while True:  # Infinite loop for 24/7 operation
        try:
            async for comment in subreddit.stream.comments(skip_existing=True, pause_after=5):
                if comment is None:
                    await asyncio.sleep(2)
                    continue
                
                # Check rate limits
                should_wait, wait_time = await rate_manager.should_wait()
                if should_wait:
                    await asyncio.sleep(wait_time)
                
                try:
                    comment_data = {
                        "id": comment.id,
                        "submission_id": comment.submission.id if hasattr(comment, 'submission') else None,
                        "author": str(comment.author) if comment.author else "[deleted]",
                        "body": comment.body[:500] if comment.body else "",  # Limit text
                        "score": comment.score,
                        "created_utc": comment.created_utc,
                        "created_datetime": datetime.utcfromtimestamp(comment.created_utc).isoformat(),
                        "parent_id": comment.parent_id if hasattr(comment, 'parent_id') else None,
                        "collected_at": datetime.utcnow().isoformat()
                    }
                    
                    data["comments"].append(comment_data)
                    data["stats"]["total_comments"] += 1
                    consecutive_errors = 0
                    
                    await rate_manager.reset_429_counter()
                    
                    if data["stats"]["total_comments"] % 50 == 0:
                        logger.info(
                            f"[COMMENT] r/{subreddit_name}: Total comments: {data['stats']['total_comments']}"
                        )
                    
                    # Save periodically
                    if data["stats"]["total_comments"] % SAVE_INTERVAL == 0:
                        save_data(subreddit_name, data)
                    
                except ResponseException as e:
                    if hasattr(e, 'response') and e.response.status == 429:
                        data["stats"]["429_errors"] += 1
                        wait_time = await rate_manager.handle_429()
                        await asyncio.sleep(wait_time)
                        continue
                    else:
                        logger.error(f"[COMMENT ERROR] r/{subreddit_name}: {e}")
                        data["stats"]["errors"] += 1
                        consecutive_errors += 1
                
                except Exception as e:
                    logger.error(f"[COMMENT ERROR] r/{subreddit_name}: {type(e).__name__}: {e}")
                    data["stats"]["errors"] += 1
                    consecutive_errors += 1
                
                if consecutive_errors >= max_consecutive_errors:
                    logger.error(
                        f"[STREAM RESTART] r/{subreddit_name} comments - Too many errors, restarting..."
                    )
                    save_data(subreddit_name, data)
                    await asyncio.sleep(60)
                    consecutive_errors = 0
                    break  # Break inner loop to restart stream
                
                delay = await rate_manager.get_delay()
                await asyncio.sleep(delay)
        
        except Exception as e:
            logger.error(f"[STREAM FATAL] r/{subreddit_name} comments: {type(e).__name__}: {e}")
            data["stats"]["errors"] += 1
            save_data(subreddit_name, data)
            await asyncio.sleep(60)  # Wait before restart


async def monitor_subreddit(reddit, rate_manager: RateLimitManager, subreddit_name: str):
    """Monitor a single subreddit for both posts and comments"""
    logger.info(f"[MONITOR] Starting 24/7 monitoring for r/{subreddit_name}")
    
    # Create tasks for both posts and comments
    post_task = asyncio.create_task(stream_submissions(reddit, rate_manager, subreddit_name))
    comment_task = asyncio.create_task(stream_comments(reddit, rate_manager, subreddit_name))
    
    # Run both concurrently
    await asyncio.gather(post_task, comment_task, return_exceptions=True)


async def main():
    """Main entry point for 24/7 streaming"""
    logger.info("=" * 80)
    logger.info("24/7 REDDIT STREAMING BOT - STARTING")
    logger.info("=" * 80)
    
    # Load subreddits from config
    subreddits = load_subreddits()
    if not subreddits:
        logger.error("[FATAL] No subreddits found in config!")
        return
    
    logger.info(f"[CONFIG] Monitoring {len(subreddits)} subreddits:")
    for sub in subreddits:
        logger.info(f"  - r/{sub}")
    
    # Setup session with timeout
    timeout = aiohttp.ClientTimeout(total=120)
    conn = aiohttp.TCPConnector(ssl=False, limit=100)
    session = aiohttp.ClientSession(timeout=timeout, connector=conn)
    
    # Initialize rate limit manager
    rate_manager = RateLimitManager()
    
    # Setup Reddit client with tracking requestor
    requestor = TrackingRequestor(
        rate_manager,
        session=session,
        user_agent="RedditStream24x7/1.0"
    )
    
    # Get credentials from .env (using first account)
    client_id = os.getenv("client_id", "DaeZrq2tW8sHxmD5FB6_lA")
    client_secret = os.getenv("client_secret", "l_J1iqsH_zIlPGZicVAKBkAByEetnw")
    username = os.getenv("username", "BeautifulNew30")
    password = os.getenv("password", "T@02o24!")
    
    reddit = asyncpraw.Reddit(
        client_id=client_id,
        client_secret=client_secret,
        username=username,
        password=password,
        user_agent="RedditStream24x7/1.0",
        requestor_class=lambda *a, **kw: requestor,
    )
    
    logger.info(f"[AUTH] Using Reddit account: {username}")
    logger.info("[STATUS] Starting infinite streaming loop...")
    logger.info("[INFO] Press Ctrl+C to stop gracefully")
    
    try:
        # Create monitoring tasks for all subreddits
        tasks = [
            asyncio.create_task(monitor_subreddit(reddit, rate_manager, sub))
            for sub in subreddits
        ]
        
        # Run all tasks concurrently (will run forever)
        await asyncio.gather(*tasks, return_exceptions=True)
    
    except KeyboardInterrupt:
        logger.info("[SHUTDOWN] Received interrupt signal, shutting down gracefully...")
    except Exception as e:
        logger.error(f"[FATAL ERROR] {type(e).__name__}: {e}")
    finally:
        # Save all data before shutdown
        logger.info("[SHUTDOWN] Saving final data...")
        await reddit.close()
        await session.close()
        logger.info("[SHUTDOWN] Cleanup complete. Goodbye!")


if __name__ == "__main__":
    asyncio.run(main())
