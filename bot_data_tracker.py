#!/usr/bin/env python3
"""
bot_data_tracker.py

Tracks all bot posts and comments in SQLite database.
Zero additional API calls - uses data from bot actions.
"""

import sqlite3
import json
import datetime as dt
from enum import Enum
from typing import Optional, List
from pydantic import BaseModel, Field
import logging

logger = logging.getLogger(__name__)


class RedditDataType(str, Enum):
    POST = "post"
    COMMENT = "comment"


class RedditContent(BaseModel):
    """The content model for Reddit data."""
    
    class Config:
        extra = "forbid"
    
    id: str = Field(description="The unique ID of the post/comment")
    url: str = Field(description="URL of the post/comment")
    username: str
    community: str = Field(
        alias="communityName", 
        description="The subreddit. Includes the 'r/' prefix"
    )
    body: str = Field()
    created_at: dt.datetime = Field(alias="createdAt")
    data_type: RedditDataType = Field(alias="dataType")
    
    # Post-only fields
    title: Optional[str] = Field(
        description="Title of the post. Empty for comments", 
        default=None
    )
    
    # Comment-only fields
    parent_id: Optional[str] = Field(
        description="The ID of the parent comment. Only applicable to comments.",
        alias="parentId",
        default=None,
    )
    
    # Media fields
    media: Optional[List[str]] = Field(
        default=None,
        description="A list of media URLs associated with the post/comment.",
    )
    is_nsfw: Optional[bool] = Field(
        default=None,
        description="Whether the post/comment is marked as NSFW.",
    )
    
    # Score fields
    score: Optional[int] = Field(
        default=None,
        description="Net score (upvotes minus downvotes).",
    )
    upvote_ratio: Optional[float] = Field(
        default=None,
        description="Ratio of upvotes to total votes (0.0-1.0).",
    )
    num_comments: Optional[int] = Field(
        default=None,
        description="Number of comments on the post (submissions only).",
    )


class BotDataTracker:
    """Tracks all bot activity in SQLite database."""
    
    def __init__(self, db_path: str = "bot_activity.db"):
        self.db_path = db_path
        self.conn = None
        self._initialize_db()
    
    def _initialize_db(self):
        """Create database and tables if they don't exist."""
        try:
            self.conn = sqlite3.connect(self.db_path, check_same_thread=False)
            cursor = self.conn.cursor()
            
            # Create posts table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS reddit_content (
                    id TEXT PRIMARY KEY,
                    url TEXT NOT NULL,
                    username TEXT NOT NULL,
                    community TEXT NOT NULL,
                    body TEXT NOT NULL,
                    created_at TIMESTAMP NOT NULL,
                    data_type TEXT NOT NULL,
                    title TEXT,
                    parent_id TEXT,
                    media TEXT,
                    is_nsfw INTEGER,
                    score INTEGER,
                    upvote_ratio REAL,
                    num_comments INTEGER,
                    content_json TEXT NOT NULL,
                    scraped_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            
            # Create indexes for faster queries
            cursor.execute("""
                CREATE INDEX IF NOT EXISTS idx_username 
                ON reddit_content(username)
            """)
            cursor.execute("""
                CREATE INDEX IF NOT EXISTS idx_community 
                ON reddit_content(community)
            """)
            cursor.execute("""
                CREATE INDEX IF NOT EXISTS idx_data_type 
                ON reddit_content(data_type)
            """)
            cursor.execute("""
                CREATE INDEX IF NOT EXISTS idx_created_at 
                ON reddit_content(created_at)
            """)
            
            # Create summary statistics table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS activity_summary (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    username TEXT NOT NULL,
                    total_posts INTEGER DEFAULT 0,
                    total_comments INTEGER DEFAULT 0,
                    communities TEXT,
                    last_activity TIMESTAMP,
                    UNIQUE(username)
                )
            """)
            
            self.conn.commit()
            logger.info(f"[TRACKER] Database initialized: {self.db_path}")
            
        except Exception as e:
            logger.error(f"[TRACKER] Database initialization error: {e}")
    
    def track_post(
        self,
        post_id: str,
        username: str,
        subreddit: str,
        title: str,
        body: str,
        url: str,
        created_at: Optional[dt.datetime] = None,
        score: int = 1,
        num_comments: int = 0
    ) -> bool:
        """Track a bot post - NO ADDITIONAL API CALLS."""
        try:
            if created_at is None:
                created_at = dt.datetime.utcnow()
            
            # Create RedditContent object
            content = RedditContent(
                id=post_id,
                url=url,
                username=username,
                communityName=f"r/{subreddit}",
                body=body,
                createdAt=created_at,
                dataType=RedditDataType.POST,
                title=title,
                score=score,
                num_comments=num_comments,
                is_nsfw=False
            )
            
            # Store in database
            self._save_content(content)
            self._update_summary(username, is_post=True, community=f"r/{subreddit}")
            
            logger.debug(f"[TRACKER] Tracked post {post_id} by {username}")
            return True
            
        except Exception as e:
            logger.error(f"[TRACKER] Error tracking post: {e}")
            return False
    
    def track_comment(
        self,
        comment_id: str,
        username: str,
        subreddit: str,
        body: str,
        url: str,
        parent_id: str,
        created_at: Optional[dt.datetime] = None,
        score: int = 1
    ) -> bool:
        """Track a bot comment - NO ADDITIONAL API CALLS."""
        try:
            if created_at is None:
                created_at = dt.datetime.utcnow()
            
            # Create RedditContent object
            content = RedditContent(
                id=comment_id,
                url=url,
                username=username,
                communityName=f"r/{subreddit}",
                body=body,
                createdAt=created_at,
                dataType=RedditDataType.COMMENT,
                parentId=parent_id,
                score=score,
                is_nsfw=False
            )
            
            # Store in database
            self._save_content(content)
            self._update_summary(username, is_post=False, community=f"r/{subreddit}")
            
            logger.debug(f"[TRACKER] Tracked comment {comment_id} by {username}")
            return True
            
        except Exception as e:
            logger.error(f"[TRACKER] Error tracking comment: {e}")
            return False
    
    def _save_content(self, content: RedditContent):
        """Save RedditContent to database."""
        try:
            cursor = self.conn.cursor()
            
            # Convert media list to JSON string
            media_json = json.dumps(content.media) if content.media else None
            
            cursor.execute("""
                INSERT OR REPLACE INTO reddit_content
                (id, url, username, community, body, created_at, data_type,
                 title, parent_id, media, is_nsfw, score, upvote_ratio, 
                 num_comments, content_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                content.id,
                content.url,
                content.username,
                content.community,
                content.body,
                content.created_at.isoformat(),
                content.data_type.value,
                content.title,
                content.parent_id,
                media_json,
                1 if content.is_nsfw else 0,
                content.score,
                content.upvote_ratio,
                content.num_comments,
                content.json(by_alias=True)
            ))
            
            self.conn.commit()
            
        except Exception as e:
            logger.error(f"[TRACKER] Error saving content: {e}")
    
    def _update_summary(self, username: str, is_post: bool, community: str):
        """Update activity summary for username."""
        try:
            cursor = self.conn.cursor()
            
            # Get existing summary
            cursor.execute("""
                SELECT communities, total_posts, total_comments 
                FROM activity_summary 
                WHERE username = ?
            """, (username,))
            
            row = cursor.fetchone()
            
            if row:
                communities_str, total_posts, total_comments = row
                communities = set(json.loads(communities_str)) if communities_str else set()
                communities.add(community)
                
                if is_post:
                    total_posts += 1
                else:
                    total_comments += 1
                
                cursor.execute("""
                    UPDATE activity_summary
                    SET total_posts = ?, total_comments = ?, 
                        communities = ?, last_activity = ?
                    WHERE username = ?
                """, (
                    total_posts,
                    total_comments,
                    json.dumps(list(communities)),
                    dt.datetime.utcnow().isoformat(),
                    username
                ))
            else:
                # Create new summary
                cursor.execute("""
                    INSERT INTO activity_summary
                    (username, total_posts, total_comments, communities, last_activity)
                    VALUES (?, ?, ?, ?, ?)
                """, (
                    username,
                    1 if is_post else 0,
                    0 if is_post else 1,
                    json.dumps([community]),
                    dt.datetime.utcnow().isoformat()
                ))
            
            self.conn.commit()
            
        except Exception as e:
            logger.error(f"[TRACKER] Error updating summary: {e}")
    
    def get_stats(self) -> dict:
        """Get overall statistics."""
        try:
            cursor = self.conn.cursor()
            
            # Total posts and comments
            cursor.execute("""
                SELECT data_type, COUNT(*) 
                FROM reddit_content 
                GROUP BY data_type
            """)
            type_counts = dict(cursor.fetchall())
            
            # Posts by community
            cursor.execute("""
                SELECT community, COUNT(*) 
                FROM reddit_content 
                WHERE data_type = 'post'
                GROUP BY community
                ORDER BY COUNT(*) DESC
            """)
            posts_by_community = dict(cursor.fetchall())
            
            # Activity by username
            cursor.execute("""
                SELECT username, total_posts, total_comments 
                FROM activity_summary
                ORDER BY (total_posts + total_comments) DESC
            """)
            user_activity = cursor.fetchall()
            
            return {
                "total_posts": type_counts.get("post", 0),
                "total_comments": type_counts.get("comment", 0),
                "posts_by_community": posts_by_community,
                "user_activity": [
                    {"username": u, "posts": p, "comments": c}
                    for u, p, c in user_activity
                ]
            }
            
        except Exception as e:
            logger.error(f"[TRACKER] Error getting stats: {e}")
            return {}
    
    def get_content_by_username(self, username: str, limit: int = 100) -> List[dict]:
        """Get all content for a specific username."""
        try:
            cursor = self.conn.cursor()
            cursor.execute("""
                SELECT content_json 
                FROM reddit_content 
                WHERE username = ?
                ORDER BY created_at DESC
                LIMIT ?
            """, (username, limit))
            
            results = []
            for row in cursor.fetchall():
                results.append(json.loads(row[0]))
            
            return results
            
        except Exception as e:
            logger.error(f"[TRACKER] Error getting content: {e}")
            return []
    
    def get_posts_by_community(self, community: str, limit: int = 100) -> List[dict]:
        """Get all posts for a specific community."""
        try:
            cursor = self.conn.cursor()
            cursor.execute("""
                SELECT content_json 
                FROM reddit_content 
                WHERE community = ? AND data_type = 'post'
                ORDER BY created_at DESC
                LIMIT ?
            """, (community, limit))
            
            results = []
            for row in cursor.fetchall():
                results.append(json.loads(row[0]))
            
            return results
            
        except Exception as e:
            logger.error(f"[TRACKER] Error getting posts: {e}")
            return []
    
    def export_to_json(self, output_file: str = "bot_activity_export.json"):
        """Export all data to JSON file."""
        try:
            cursor = self.conn.cursor()
            cursor.execute("""
                SELECT content_json 
                FROM reddit_content 
                ORDER BY created_at DESC
            """)
            
            data = []
            for row in cursor.fetchall():
                data.append(json.loads(row[0]))
            
            with open(output_file, 'w') as f:
                json.dump(data, f, indent=2)
            
            logger.info(f"[TRACKER] Exported {len(data)} items to {output_file}")
            return True
            
        except Exception as e:
            logger.error(f"[TRACKER] Error exporting: {e}")
            return False
    
    def close(self):
        """Close database connection."""
        if self.conn:
            self.conn.close()
            logger.info("[TRACKER] Database connection closed")


# Singleton instance
_tracker_instance = None

def get_tracker(db_path: str = "bot_activity.db") -> BotDataTracker:
    """Get or create tracker instance."""
    global _tracker_instance
    if _tracker_instance is None:
        _tracker_instance = BotDataTracker(db_path)
    return _tracker_instance
