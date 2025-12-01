#!/usr/bin/env python3
"""
pagination_manager.py

Manages scraping pagination state in JSON to enable:
✅ Resume scraping from where left off
✅ Track progress per job per account
✅ Handle account rotation seamlessly
✅ Persist state across restarts
"""

import json
import os
import asyncio
from datetime import datetime
from typing import Dict, Any, Optional
from pathlib import Path


class PaginationManager:
    """Manages pagination state for distributed scraping"""
    
    def __init__(self, state_file: str = "pagination_state.json"):
        self.state_file = state_file
        self.lock = asyncio.Lock()
        self.state: Dict[str, Any] = self._load_state()
    
    def _load_state(self) -> Dict[str, Any]:
        """Load existing pagination state or create new"""
        if os.path.exists(self.state_file):
            try:
                with open(self.state_file, 'r') as f:
                    return json.load(f)
            except Exception as e:
                print(f"[PAGINATION] Error loading state: {e}, creating new state")
        
        return {
            "jobs": {},  # job_id -> job state
            "last_updated": datetime.utcnow().isoformat()
        }
    
    async def _save_state(self):
        """Save state atomically"""
        self.state["last_updated"] = datetime.utcnow().isoformat()
        temp_file = f"{self.state_file}.tmp"
        
        try:
            with open(temp_file, 'w') as f:
                json.dump(self.state, f, indent=2)
            os.replace(temp_file, self.state_file)
        except Exception as e:
            print(f"[PAGINATION] Error saving state: {e}")
            if os.path.exists(temp_file):
                os.remove(temp_file)
    
    async def get_job_state(self, job_id: str) -> Dict[str, Any]:
        """Get state for a specific job"""
        async with self.lock:
            if job_id not in self.state["jobs"]:
                self.state["jobs"][job_id] = {
                    "job_id": job_id,
                    "status": "pending",  # pending, in_progress, completed, failed
                    "current_account": None,
                    "total_posts_collected": 0,
                    "total_comments_collected": 0,
                    "pagination": {
                        "last_post_id": None,
                        "last_post_timestamp": None,
                        "last_batch_count": 0,
                        "reached_end": False
                    },
                    "accounts_used": [],  # Track which accounts worked on this
                    "started_at": None,
                    "completed_at": None,
                    "error": None
                }
            return self.state["jobs"][job_id].copy()
    
    async def update_job_state(
        self,
        job_id: str,
        status: Optional[str] = None,
        current_account: Optional[str] = None,
        posts_collected: Optional[int] = None,
        comments_collected: Optional[int] = None,
        last_post_id: Optional[str] = None,
        last_post_timestamp: Optional[float] = None,
        reached_end: Optional[bool] = None,
        error: Optional[str] = None
    ):
        """Update job state"""
        async with self.lock:
            if job_id not in self.state["jobs"]:
                await self.get_job_state(job_id)  # Initialize
            
            job_state = self.state["jobs"][job_id]
            
            if status:
                job_state["status"] = status
                if status == "in_progress" and not job_state["started_at"]:
                    job_state["started_at"] = datetime.utcnow().isoformat()
                elif status == "completed":
                    job_state["completed_at"] = datetime.utcnow().isoformat()
            
            if current_account:
                job_state["current_account"] = current_account
                if current_account not in job_state["accounts_used"]:
                    job_state["accounts_used"].append(current_account)
            
            if posts_collected is not None:
                job_state["total_posts_collected"] += posts_collected
            
            if comments_collected is not None:
                job_state["total_comments_collected"] += comments_collected
            
            if last_post_id:
                job_state["pagination"]["last_post_id"] = last_post_id
            
            if last_post_timestamp:
                job_state["pagination"]["last_post_timestamp"] = last_post_timestamp
            
            if reached_end is not None:
                job_state["pagination"]["reached_end"] = reached_end
            
            if error:
                job_state["error"] = error
                job_state["status"] = "failed"
            
            await self._save_state()
    
    async def get_resume_point(self, job_id: str) -> Dict[str, Any]:
        """Get the point from which to resume scraping"""
        state = await self.get_job_state(job_id)
        return {
            "last_post_id": state["pagination"]["last_post_id"],
            "last_timestamp": state["pagination"]["last_post_timestamp"],
            "posts_collected": state["total_posts_collected"],
            "reached_end": state["pagination"]["reached_end"]
        }
    
    async def mark_account_switch(
        self,
        job_id: str,
        old_account: str,
        new_account: str,
        reason: str = "rate_limit"
    ):
        """Record account switch for a job"""
        async with self.lock:
            if job_id in self.state["jobs"]:
                job_state = self.state["jobs"][job_id]
                if "account_switches" not in job_state:
                    job_state["account_switches"] = []
                
                job_state["account_switches"].append({
                    "timestamp": datetime.utcnow().isoformat(),
                    "from_account": old_account,
                    "to_account": new_account,
                    "reason": reason,
                    "posts_at_switch": job_state["total_posts_collected"]
                })
                
                job_state["current_account"] = new_account
                if new_account not in job_state["accounts_used"]:
                    job_state["accounts_used"].append(new_account)
                
                await self._save_state()
    
    async def get_all_jobs_status(self) -> Dict[str, Any]:
        """Get status of all jobs"""
        async with self.lock:
            return {
                "total_jobs": len(self.state["jobs"]),
                "pending": sum(1 for j in self.state["jobs"].values() if j["status"] == "pending"),
                "in_progress": sum(1 for j in self.state["jobs"].values() if j["status"] == "in_progress"),
                "completed": sum(1 for j in self.state["jobs"].values() if j["status"] == "completed"),
                "failed": sum(1 for j in self.state["jobs"].values() if j["status"] == "failed"),
                "jobs": self.state["jobs"].copy()
            }
    
    async def reset_job(self, job_id: str):
        """Reset a job to start fresh"""
        async with self.lock:
            if job_id in self.state["jobs"]:
                del self.state["jobs"][job_id]
                await self._save_state()
