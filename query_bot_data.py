#!/usr/bin/env python3
"""
query_bot_data.py

Query utility for bot activity database.
Access all scraped posts and comments with zero additional API calls.
"""

import argparse
import json
from bot_data_tracker import get_tracker


def show_stats():
    """Display overall statistics"""
    tracker = get_tracker()
    stats = tracker.get_stats()
    
    print("\n" + "="*60)
    print("BOT ACTIVITY STATISTICS")
    print("="*60)
    print(f"\nTotal Posts:    {stats.get('total_posts', 0)}")
    print(f"Total Comments: {stats.get('total_comments', 0)}")
    
    print("\n" + "-"*60)
    print("POSTS BY COMMUNITY")
    print("-"*60)
    for community, count in list(stats.get('posts_by_community', {}).items())[:10]:
        print(f"  {community:30} {count:5} posts")
    
    print("\n" + "-"*60)
    print("TOP 10 ACCOUNTS BY ACTIVITY")
    print("-"*60)
    for user_data in stats.get('user_activity', [])[:10]:
        username = user_data['username']
        posts = user_data['posts']
        comments = user_data['comments']
        total = posts + comments
        print(f"  {username:30} {total:3} total ({posts}p, {comments}c)")


def show_account_activity(username):
    """Display activity for specific account"""
    tracker = get_tracker()
    content = tracker.get_content_by_username(username, limit=50)
    
    if not content:
        print(f"\nNo activity found for {username}")
        return
    
    print(f"\n{'='*60}")
    print(f"ACTIVITY FOR {username}")
    print(f"{'='*60}")
    print(f"Total items: {len(content)}")
    
    posts = [c for c in content if c['dataType'] == 'post']
    comments = [c for c in content if c['dataType'] == 'comment']
    
    print(f"Posts: {len(posts)}, Comments: {len(comments)}")
    
    print(f"\n{'-'*60}")
    print("RECENT POSTS")
    print(f"{'-'*60}")
    for item in posts[:5]:
        print(f"\n  [{item['communityName']}] {item.get('title', 'N/A')}")
        print(f"  ID: {item['id']} | URL: {item['url']}")
        print(f"  Posted: {item['createdAt']}")
    
    print(f"\n{'-'*60}")
    print("RECENT COMMENTS")
    print(f"{'-'*60}")
    for item in comments[:5]:
        print(f"\n  [{item['communityName']}] {item['body'][:80]}...")
        print(f"  ID: {item['id']} | Parent: {item.get('parentId', 'N/A')}")
        print(f"  Posted: {item['createdAt']}")


def show_community_posts(community):
    """Display posts for specific community"""
    tracker = get_tracker()
    
    # Add r/ prefix if not present
    if not community.startswith('r/'):
        community = f'r/{community}'
    
    posts = tracker.get_posts_by_community(community, limit=50)
    
    if not posts:
        print(f"\nNo posts found for {community}")
        return
    
    print(f"\n{'='*60}")
    print(f"POSTS IN {community}")
    print(f"{'='*60}")
    print(f"Total posts: {len(posts)}")
    
    for i, post in enumerate(posts[:10], 1):
        print(f"\n{i}. {post.get('title', 'N/A')}")
        print(f"   By: {post['username']} | Score: {post.get('score', 0)}")
        print(f"   ID: {post['id']} | Comments: {post.get('num_comments', 0)}")
        print(f"   URL: {post['url']}")
        print(f"   Posted: {post['createdAt']}")


def export_data(output_file):
    """Export all data to JSON"""
    tracker = get_tracker()
    success = tracker.export_to_json(output_file)
    
    if success:
        print(f"\n✅ Data exported successfully to {output_file}")
    else:
        print(f"\n❌ Failed to export data")


def main():
    parser = argparse.ArgumentParser(
        description='Query bot activity database (zero API calls)',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Show overall statistics
  python query_bot_data.py --stats

  # Show activity for specific account
  python query_bot_data.py --account BeautifulNew30

  # Show posts in specific subreddit
  python query_bot_data.py --community bitcoin

  # Export all data to JSON
  python query_bot_data.py --export my_data.json
        """
    )
    
    parser.add_argument('--stats', action='store_true',
                       help='Show overall statistics')
    parser.add_argument('--account', type=str,
                       help='Show activity for specific account')
    parser.add_argument('--community', type=str,
                       help='Show posts in specific community/subreddit')
    parser.add_argument('--export', type=str, metavar='FILE',
                       help='Export all data to JSON file')
    parser.add_argument('--db', type=str, default='bot_activity.db',
                       help='Database file path (default: bot_activity.db)')
    
    args = parser.parse_args()
    
    # Initialize tracker with custom db path if provided
    tracker = get_tracker(args.db)
    
    if args.stats:
        show_stats()
    elif args.account:
        show_account_activity(args.account)
    elif args.community:
        show_community_posts(args.community)
    elif args.export:
        export_data(args.export)
    else:
        parser.print_help()
    
    tracker.close()


if __name__ == "__main__":
    main()
