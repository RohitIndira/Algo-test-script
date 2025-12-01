#!/usr/bin/env python3
"""
reddit_multi_scraper.py

Enhanced async Reddit scraper with:
✅ JSON job parameter support
✅ Keyword and label-based search
✅ Date range filtering
✅ Complete nested comment collection
✅ Robust 429 error handling with automatic retry
✅ Pre-emptive rate limit management
✅ Exponential backoff for transient errors
✅ Comprehensive error recovery
✅ Detailed logging system
✅ Graceful degradation
"""

import os
import json
import asyncio
import aiohttp
import asyncpraw
from asyncprawcore import Requestor
from asyncprawcore.exceptions import ResponseException, RequestException
from datetime import datetime, timedelta
import random
import logging
from typing import Optional, Dict, Any, List
import time

# Import pagination manager
try:
    from pagination_manager import PaginationManager
    PAGINATION_AVAILABLE = True
except ImportError:
    logger.warning("[PAGINATION] pagination_manager.py not found, pagination disabled")
    PAGINATION_AVAILABLE = False
    PaginationManager = None

# Configuration
RATE_LIMIT_STOP = 50  # Pause when remaining <= 50
RATE_LIMIT_SLOW = 100  # Slow down when remaining <= 100
RETRY_429_WAIT = 60  # Initial wait for 429 errors (seconds)
MAX_RETRIES = 5  # Maximum retry attempts
SAVE_INTERVAL = 10  # Save every N posts

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[
        logging.FileHandler('reddit_scraper.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


class RateLimitManager:
    """Centralized rate limit management with thread-safe operations"""
    
    def __init__(self):
        self.lock = asyncio.Lock()
        self.last_remaining: Optional[float] = None
        self.last_reset: Optional[float] = None
        self.last_check_time: float = time.time()
        self.consecutive_429s: int = 0
        
    async def update(self, remaining: float, reset: float):
        """Update rate limit information from API response headers"""
        async with self.lock:
            self.last_remaining = remaining
            self.last_reset = reset
            self.last_check_time = time.time()
            logger.info(f"[RATE UPDATE] remaining={remaining}, resets_in={reset}s")
    
    async def should_wait(self) -> tuple[bool, float]:
        """Check if we should wait and return (should_wait, wait_time)"""
        async with self.lock:
            if self.last_remaining is None:
                return False, 0
            
            if self.last_remaining <= RATE_LIMIT_STOP:
                wait_time = (self.last_reset or 60) + 5
                logger.warning(
                    f"[RATE LIMIT] Remaining={self.last_remaining} <= {RATE_LIMIT_STOP}. "
                    f"Pausing for {wait_time}s"
                )
                return True, wait_time
            
            return False, 0
    
    async def get_delay(self) -> float:
        """Get appropriate delay based on current rate limit status"""
        async with self.lock:
            if self.last_remaining is None:
                return random.uniform(2, 5)
            
            if self.last_remaining <= RATE_LIMIT_SLOW:
                return random.uniform(5, 8)
            
            return random.uniform(2, 5)
    
    async def handle_429(self):
        """Handle 429 error with exponential backoff"""
        async with self.lock:
            self.consecutive_429s += 1
            wait_time = min(RETRY_429_WAIT * (2 ** (self.consecutive_429s - 1)), 300)
            logger.error(
                f"[429 ERROR] Rate limit exceeded! Attempt #{self.consecutive_429s}. "
                f"Waiting {wait_time}s before retry"
            )
            return wait_time
    
    async def reset_429_counter(self):
        """Reset consecutive 429 counter on successful request"""
        async with self.lock:
            if self.consecutive_429s > 0:
                logger.info(f"[RECOVERY] Successfully recovered from {self.consecutive_429s} consecutive 429 errors")
                self.consecutive_429s = 0


class TrackingRequestor(Requestor):
    """Custom requestor that tracks rate limits and updates manager"""
    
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


async def retry_with_backoff(func, *args, max_retries=MAX_RETRIES, **kwargs):
    """Retry function with exponential backoff for various errors"""
    last_exception = None
    
    for attempt in range(1, max_retries + 1):
        try:
            return await func(*args, **kwargs)
        except ResponseException as e:
            last_exception = e
            if hasattr(e, 'response') and e.response.status == 429:
                raise
            logger.warning(f"[RETRY {attempt}/{max_retries}] ResponseException: {e}")
            if attempt < max_retries:
                wait = min(2 ** attempt, 60)
                await asyncio.sleep(wait)
        except (RequestException, aiohttp.ClientError, asyncio.TimeoutError) as e:
            last_exception = e
            logger.warning(f"[RETRY {attempt}/{max_retries}] Network error: {type(e).__name__}: {e}")
            if attempt < max_retries:
                wait = min(2 ** attempt, 60)
                await asyncio.sleep(wait)
        except Exception as e:
            last_exception = e
            logger.error(f"[RETRY {attempt}/{max_retries}] Unexpected error: {type(e).__name__}: {e}")
            if attempt < max_retries:
                wait = min(2 ** attempt, 60)
                await asyncio.sleep(wait)
    
    logger.error(f"[RETRY FAILED] All {max_retries} attempts failed")
    raise last_exception


def extract_media(submission) -> List[str]:
    """Extract media URLs from submission"""
    urls = []
    if hasattr(submission, "url") and submission.url:
        urls.append(submission.url)
    if getattr(submission, "media", None):
        media = submission.media
        if isinstance(media, dict):
            for v in media.values():
                if isinstance(v, dict) and "url" in v:
                    urls.append(v["url"])
    return list(set(urls))


async def fetch_all_comments(submission, rate_manager: RateLimitManager) -> List[Dict[str, Any]]:
    """Fetch all comments recursively (child to child) with complete metadata"""
    
    async def _fetch():
        # Check rate limit before fetching
        should_wait, wait_time = await rate_manager.should_wait()
        if should_wait:
            await asyncio.sleep(wait_time)
        
        await submission.load()
        await submission.comments.replace_more(limit=None)
        all_comments = []
        
        def walk_comments(comment_list, parent_id=None, depth=0):
            """Recursively walk through all comments and replies"""
            for c in comment_list:
                try:
                    comment_data = {
                        "id": c.id,
                        "author": str(c.author) if c.author else None,
                        "body": c.body,
                        "score": c.score,
                        "created_utc": c.created_utc,
                        "created_datetime": datetime.utcfromtimestamp(c.created_utc).isoformat(),
                        "parent_id": parent_id,
                        "depth": depth,
                        "is_submitter": c.is_submitter,
                        "edited": c.edited if c.edited else False,
                        "distinguished": c.distinguished,
                        "stickied": c.stickied,
                        "permalink": f"https://reddit.com{c.permalink}",
                        "reply_ids": [r.id for r in c.replies] if c.replies else [],
                        "replies_count": len(c.replies) if c.replies else 0
                    }
                    all_comments.append(comment_data)
                    
                    # Recursively get all child comments
                    if c.replies:
                        walk_comments(c.replies, parent_id=c.id, depth=depth+1)
                except Exception as e:
                    logger.error(f"[COMMENT ERROR] Failed to extract comment: {e}")
        
        walk_comments(submission.comments)
        return all_comments
    
    return await retry_with_backoff(_fetch)


def save_job_results(job_id: str, data: Dict[str, Any]):
    """Save job results to JSON file"""
    filename = f"reddit_job_{job_id}.json"
    try:
        with open(filename, "w") as f:
            json.dump(data, f, indent=2)
        logger.info(f"[SAVE] Job {job_id}: {len(data['posts'])} posts → {filename}")
    except Exception as e:
        logger.error(f"[SAVE ERROR] Failed to save {filename}: {e}")


async def scrape_by_keyword(
    reddit,
    rate_manager: RateLimitManager,
    job_id: str,
    keyword: str,
    start_date: datetime,
    end_date: datetime,
    subreddit_filter: Optional[str] = None
):
    """Scrape Reddit by keyword with date range filtering"""
    logger.info(f"[JOB {job_id}] Scraping by keyword: '{keyword}' from {start_date.date()} to {end_date.date()}")
    
    data = {
        "job_id": job_id,
        "keyword": keyword,
        "subreddit_filter": subreddit_filter,
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "fetched_at": datetime.utcnow().isoformat(),
        "posts": []
    }
    
    count = 0
    consecutive_errors = 0
    max_consecutive_errors = 10
    
    try:
        # Search across all of Reddit or specific subreddit
        if subreddit_filter:
            search_target = await reddit.subreddit(subreddit_filter)
        else:
            search_target = await reddit.subreddit("all")
        
        # Search with time filter
        async for post in search_target.search(
            keyword,
            sort="new",
            time_filter="all",
            limit=None
        ):
            # Check rate limits
            should_wait, wait_time = await rate_manager.should_wait()
            if should_wait:
                await asyncio.sleep(wait_time)
            
            try:
                post_date = datetime.utcfromtimestamp(post.created_utc)
                
                # Filter by date range
                if post_date < start_date:
                    logger.info(f"[JOB {job_id}] Reached posts before start date, stopping")
                    break
                
                if post_date > end_date:
                    logger.info(f"[JOB {job_id}] Post {post.id} after end date, skipping")
                    continue
                
                # Extract post data
                media_urls = extract_media(post)
                comments = await fetch_all_comments(post, rate_manager)
                
                post_data = {
                    "id": post.id,
                    "title": post.title,
                    "author": str(post.author) if post.author else None,
                    "subreddit": str(post.subreddit),
                    "score": post.score,
                    "upvote_ratio": post.upvote_ratio,
                    "created_utc": post.created_utc,
                    "created_datetime": post_date.isoformat(),
                    "url": post.url,
                    "permalink": f"https://reddit.com{post.permalink}",
                    "num_comments": post.num_comments,
                    "media_urls": media_urls,
                    "selftext": post.selftext,
                    "is_self": post.is_self,
                    "link_flair_text": post.link_flair_text,
                    "over_18": post.over_18,
                    "spoiler": post.spoiler,
                    "stickied": post.stickied,
                    "locked": post.locked,
                    "comments": comments,
                    "comments_count": len(comments)
                }
                
                data["posts"].append(post_data)
                count += 1
                consecutive_errors = 0
                
                await rate_manager.reset_429_counter()
                
                logger.info(
                    f"[JOB {job_id}] POST {count}: r/{post.subreddit} - {post.title[:50]}... "
                    f"({len(comments)} comments)"
                )
                
                # Save progress periodically
                if count % SAVE_INTERVAL == 0:
                    save_job_results(job_id, data)
                
            except ResponseException as e:
                if hasattr(e, 'response') and e.response.status == 429:
                    wait_time = await rate_manager.handle_429()
                    await asyncio.sleep(wait_time)
                    continue
                else:
                    logger.error(f"[JOB {job_id}] Post error: {e}")
                    consecutive_errors += 1
            
            except Exception as e:
                logger.error(f"[JOB {job_id}] Post error: {type(e).__name__}: {e}")
                consecutive_errors += 1
            
            if consecutive_errors >= max_consecutive_errors:
                logger.error(f"[JOB {job_id}] Too many consecutive errors, aborting")
                break
            
            # Smart delay
            delay = await rate_manager.get_delay()
            await asyncio.sleep(delay)
    
    except Exception as e:
        logger.error(f"[JOB {job_id}] Search failed: {type(e).__name__}: {e}")
    
    finally:
        save_job_results(job_id, data)
        logger.info(f"[JOB {job_id}] Complete - Collected {count} posts")
        return data


async def scrape_by_subreddit(
    reddit,
    rate_manager: RateLimitManager,
    job_id: str,
    subreddit_name: str,
    start_date: datetime,
    end_date: datetime
):
    """Scrape specific subreddit with date range filtering"""
    logger.info(f"[JOB {job_id}] Scraping r/{subreddit_name} from {start_date.date()} to {end_date.date()}")
    
    data = {
        "job_id": job_id,
        "subreddit": subreddit_name,
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "fetched_at": datetime.utcnow().isoformat(),
        "posts": []
    }
    
    count = 0
    consecutive_errors = 0
    max_consecutive_errors = 10
    
    try:
        subreddit = await reddit.subreddit(subreddit_name)
        
        async for post in subreddit.new(limit=None):
            # Check rate limits
            should_wait, wait_time = await rate_manager.should_wait()
            if should_wait:
                await asyncio.sleep(wait_time)
            
            try:
                post_date = datetime.utcfromtimestamp(post.created_utc)
                
                # Filter by date range
                if post_date < start_date:
                    logger.info(f"[JOB {job_id}] Reached posts before start date, stopping")
                    break
                
                if post_date > end_date:
                    logger.info(f"[JOB {job_id}] Post {post.id} after end date, skipping")
                    continue
                
                # Extract post data
                media_urls = extract_media(post)
                comments = await fetch_all_comments(post, rate_manager)
                
                post_data = {
                    "id": post.id,
                    "title": post.title,
                    "author": str(post.author) if post.author else None,
                    "subreddit": str(post.subreddit),
                    "score": post.score,
                    "upvote_ratio": post.upvote_ratio,
                    "created_utc": post.created_utc,
                    "created_datetime": post_date.isoformat(),
                    "url": post.url,
                    "permalink": f"https://reddit.com{post.permalink}",
                    "num_comments": post.num_comments,
                    "media_urls": media_urls,
                    "selftext": post.selftext,
                    "is_self": post.is_self,
                    "link_flair_text": post.link_flair_text,
                    "over_18": post.over_18,
                    "spoiler": post.spoiler,
                    "stickied": post.stickied,
                    "locked": post.locked,
                    "comments": comments,
                    "comments_count": len(comments)
                }
                
                data["posts"].append(post_data)
                count += 1
                consecutive_errors = 0
                
                await rate_manager.reset_429_counter()
                
                logger.info(
                    f"[JOB {job_id}] POST {count}: {post.title[:50]}... "
                    f"({len(comments)} comments)"
                )
                
                # Save progress periodically
                if count % SAVE_INTERVAL == 0:
                    save_job_results(job_id, data)
                
            except ResponseException as e:
                if hasattr(e, 'response') and e.response.status == 429:
                    wait_time = await rate_manager.handle_429()
                    await asyncio.sleep(wait_time)
                    continue
                else:
                    logger.error(f"[JOB {job_id}] Post error: {e}")
                    consecutive_errors += 1
            
            except Exception as e:
                logger.error(f"[JOB {job_id}] Post error: {type(e).__name__}: {e}")
                consecutive_errors += 1
            
            if consecutive_errors >= max_consecutive_errors:
                logger.error(f"[JOB {job_id}] Too many consecutive errors, aborting")
                break
            
            # Smart delay
            delay = await rate_manager.get_delay()
            await asyncio.sleep(delay)
    
    except Exception as e:
        logger.error(f"[JOB {job_id}] Scrape failed: {type(e).__name__}: {e}")
    
    finally:
        save_job_results(job_id, data)
        logger.info(f"[JOB {job_id}] Complete - Collected {count} posts")
        return data


async def process_job(reddit, rate_manager: RateLimitManager, job: Dict[str, Any]):
    """Process a single job from JSON parameters with enhanced priority logic"""
    job_id = job.get("id", "unknown")
    params = job.get("params", {})
    
    keyword = params.get("keyword")
    label = params.get("label")
    start_datetime_str = params.get("post_start_datetime")
    end_datetime_str = params.get("post_end_datetime")
    
    # Handle null dates - default to last 30 days
    if not start_datetime_str or start_datetime_str is None:
        start_date = datetime.utcnow() - timedelta(days=30)
        logger.info(f"[JOB {job_id}] start_datetime is null, using last 30 days: {start_date.date()}")
    else:
        try:
            start_date = datetime.fromisoformat(start_datetime_str.replace('Z', '+00:00'))
        except Exception as e:
            logger.error(f"[JOB {job_id}] Invalid start_datetime: {start_datetime_str}, using last 30 days")
            start_date = datetime.utcnow() - timedelta(days=30)
    
    if not end_datetime_str or end_datetime_str is None:
        end_date = datetime.utcnow()
        logger.info(f"[JOB {job_id}] end_datetime is null, using current time: {end_date.date()}")
    else:
        try:
            end_date = datetime.fromisoformat(end_datetime_str.replace('Z', '+00:00'))
        except Exception as e:
            logger.error(f"[JOB {job_id}] Invalid end_datetime: {end_datetime_str}, using current time")
            end_date = datetime.utcnow()
    
    # Extract subreddit from label (e.g., "r/solana" -> "solana")
    subreddit_name = None
    if label:
        if label.startswith("r/"):
            subreddit_name = label[2:]
        else:
            subreddit_name = label
    
    logger.info(f"[JOB {job_id}] Configuration: label='{label}', keyword='{keyword}', dates={start_date.date()} to {end_date.date()}")
    
    # PRIORITY SCRAPING LOGIC:
    # 1. First: Scrape by label (subreddit) if exists
    # 2. Second: Scrape by label + keyword if both exist
    # 3. Third: Scrape by keyword only if no label
    
    all_results = []
    
    # Priority 1: Scrape by LABEL only (get all posts from subreddit)
    if subreddit_name and not keyword:
        logger.info(f"[JOB {job_id}] PRIORITY 1: Scraping all posts from r/{subreddit_name}")
        result = await scrape_by_subreddit(reddit, rate_manager, job_id, subreddit_name, start_date, end_date)
        if result:
            all_results.append(result)
        return result
    
    # Priority 2: Scrape by LABEL first, then LABEL + KEYWORD
    elif subreddit_name and keyword:
        logger.info(f"[JOB {job_id}] PRIORITY 2a: First scraping all posts from r/{subreddit_name}")
        result1 = await scrape_by_subreddit(reddit, rate_manager, f"{job_id}_label", subreddit_name, start_date, end_date)
        if result1:
            all_results.append(result1)
        
        # Add delay between strategies
        logger.info(f"[JOB {job_id}] Waiting 5s before keyword search...")
        await asyncio.sleep(5)
        
        logger.info(f"[JOB {job_id}] PRIORITY 2b: Now searching keyword '{keyword}' in r/{subreddit_name}")
        result2 = await scrape_by_keyword(reddit, rate_manager, f"{job_id}_label_keyword", keyword, start_date, end_date, subreddit_name)
        if result2:
            all_results.append(result2)
        
        # Combine results
        combined = {
            "job_id": job_id,
            "strategy": "label_then_label+keyword",
            "label": label,
            "keyword": keyword,
            "start_date": start_date.isoformat(),
            "end_date": end_date.isoformat(),
            "fetched_at": datetime.utcnow().isoformat(),
            "label_only_posts": len(result1.get("posts", [])) if result1 else 0,
            "label_keyword_posts": len(result2.get("posts", [])) if result2 else 0,
            "total_posts": (len(result1.get("posts", [])) if result1 else 0) + (len(result2.get("posts", [])) if result2 else 0),
            "results": all_results
        }
        save_job_results(job_id, combined)
        return combined
    
    # Priority 3: Scrape by KEYWORD only (across all Reddit)
    elif keyword and not subreddit_name:
        logger.info(f"[JOB {job_id}] PRIORITY 3: Searching keyword '{keyword}' across all Reddit")
        result = await scrape_by_keyword(reddit, rate_manager, job_id, keyword, start_date, end_date)
        if result:
            all_results.append(result)
        return result
    
    else:
        logger.error(f"[JOB {job_id}] No keyword or label provided, skipping")
        return None


def load_reddit_credentials(env_file='envActive'):
    """Load Reddit credentials from envActive file"""
    try:
        with open(env_file, 'r') as f:
            lines = f.readlines()
        
        credentials = {}
        for line in lines:
            line = line.strip()
            if not line or line.startswith('#'):
                continue
            
            parts = line.split('\t')
            if len(parts) >= 2:
                key = parts[0].strip()
                value = parts[1].strip().strip('"')
                
                if key == 'client_id' and 'client_id' not in credentials:
                    credentials['client_id'] = value
                elif key == 'client_secret' and 'client_secret' not in credentials:
                    credentials['client_secret'] = value
                elif key == 'username' and 'username' not in credentials:
                    credentials['username'] = value
                elif key == 'password' and 'password' not in credentials:
                    credentials['password'] = value
                elif key == 'proxy_url' and 'proxy_url' not in credentials:
                    credentials['proxy_url'] = value
        
        if all(k in credentials for k in ['client_id', 'client_secret', 'username', 'password']):
            logger.info(f"[CREDENTIALS] Loaded from {env_file}: user={credentials['username']}")
            return credentials
        else:
            logger.error(f"[CREDENTIALS] Missing required fields in {env_file}")
            return None
    except Exception as e:
        logger.error(f"[CREDENTIALS] Failed to load {env_file}: {e}")
        return None


async def scrape_from_json_config(config_path: str):
    """Main function to scrape from JSON configuration file"""
    logger.info("=" * 80)
    logger.info("Reddit Multi-Scraper with JSON Config")
    logger.info("=" * 80)
    
    # Load JSON config
    try:
        with open(config_path, 'r') as f:
            config = json.load(f)
        logger.info(f"[CONFIG] Loaded from {config_path}")
    except Exception as e:
        logger.error(f"[CONFIG ERROR] Failed to load {config_path}: {e}")
        return
    
    # Handle both list format and object with "jobs" key
    if isinstance(config, list):
        jobs = config
    else:
        jobs = config.get("jobs", [])
    
    if not jobs:
        logger.error("[CONFIG ERROR] No jobs found in config")
        return
    
    logger.info(f"[CONFIG] Found {len(jobs)} job(s) to process")
    
    # Load Reddit credentials from envActive
    creds = load_reddit_credentials('envActive')
    if not creds:
        logger.error("[ERROR] Failed to load Reddit credentials from envActive")
        return
    
    # Setup proxy
    proxy_url, proxy_auth = None, None
    
    if 'proxy_url' in creds and creds['proxy_url']:
        try:
            # Parse proxy_url format: http://user:pass@host:port
            proxy_full = creds['proxy_url']
            if proxy_full.startswith('http://'):
                proxy_full = proxy_full[7:]  # Remove http://
            
            auth_host = proxy_full.split('@')
            if len(auth_host) == 2:
                user_pass = auth_host[0].split(':')
                host_port = auth_host[1]
                proxy_url = f"http://{host_port}"
                proxy_auth = aiohttp.BasicAuth(user_pass[0], user_pass[1])
                logger.info(f"[PROXY] Using {proxy_url} with auth user={user_pass[0]}")
            else:
                logger.warning("[PROXY] Invalid proxy_url format in envActive")
        except Exception as e:
            logger.warning(f"[PROXY] Failed to parse proxy: {e}")
    
    # Setup session
    timeout = aiohttp.ClientTimeout(total=120)
    conn = aiohttp.TCPConnector(ssl=False)
    session = aiohttp.ClientSession(timeout=timeout, connector=conn)
    
    if proxy_url:
        original_request = session._request
        async def proxy_request(method, url, **kwargs):
            kwargs["proxy"] = proxy_url
            kwargs["proxy_auth"] = proxy_auth
            return await original_request(method, url, **kwargs)
        session._request = proxy_request
    
    # Initialize rate limit manager
    rate_manager = RateLimitManager()
    
    # Setup Reddit client
    requestor = TrackingRequestor(rate_manager, session=session, user_agent="RedditJobScraper/1.0")
    
    reddit = asyncpraw.Reddit(
        client_id=creds['client_id'],
        client_secret=creds['client_secret'],
        username=creds['username'],
        password=creds['password'],
        user_agent="RedditJobScraper/1.0",
        requestor_class=lambda *a, **kw: requestor,
    )
    
    try:
        # Process all jobs
        for i, job in enumerate(jobs, 1):
            logger.info(f"\n[PROCESSING] Job {i}/{len(jobs)}: {job.get('id')}")
            try:
                await process_job(reddit, rate_manager, job)
            except Exception as e:
                logger.error(f"[JOB ERROR] Job {job.get('id')} failed: {e}")
            
            # Delay between jobs
            if i < len(jobs):
                delay = random.uniform(5, 10)
                logger.info(f"[DELAY] Waiting {delay:.1f}s before next job")
                await asyncio.sleep(delay)
        
        logger.info("\n[COMPLETE] All jobs processed")
        
    except KeyboardInterrupt:
        logger.info("[SHUTDOWN] Received interrupt signal")
    except Exception as e:
        logger.error(f"[FATAL ERROR] {type(e).__name__}: {e}")
    finally:
        await reddit.close()
        await session.close()
        logger.info("[SHUTDOWN] Cleanup complete")


async def main():
    """Main entry point - supports both JSON config and legacy mode"""
    
    # Check if JSON config file is provided via environment variable, default to scraping_config.json
    config_file = os.getenv("REDDIT_CONFIG_FILE", "scraping_config.json")
    
    if os.path.exists(config_file):
        logger.info(f"[MODE] JSON Config Mode - using {config_file}")
        await scrape_from_json_config(config_file)
    else:
        logger.error(f"[ERROR] Config file not found: {config_file}")
        logger.info("[INFO] Please create jobs_config.json or set REDDIT_CONFIG_FILE environment variable")


if __name__ == "__main__":
    asyncio.run(main())
