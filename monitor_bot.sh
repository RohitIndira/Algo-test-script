#!/bin/bash
# Enterprise Reddit Bot Monitoring Script

echo "=================================="
echo "Bot Monitoring Dashboard"
echo "=================================="
echo ""

# Check if bot is running
if pgrep -f "enterprise_reddit_bot.py" > /dev/null; then
    echo "✅ Bot Status: RUNNING"
    PID=$(pgrep -f "enterprise_reddit_bot.py")
    echo "   PID: $PID"
else
    echo "❌ Bot Status: STOPPED"
    exit 1
fi

echo ""
echo "=================================="
echo "Real-time Statistics"
echo "=================================="

if [ -f "bot_tracking.json" ]; then
    echo ""
    echo "📊 Overall Performance:"
    echo "   Total Posts:    $(jq -r '.manager_info.total_posts' bot_tracking.json)"
    echo "   Total Comments: $(jq -r '.manager_info.total_comments' bot_tracking.json)"
    echo "   Total Upvotes:  $(jq -r '.manager_info.total_upvotes' bot_tracking.json)"
    echo "   Total Errors:   $(jq -r '.manager_info.total_errors' bot_tracking.json)"
    echo ""
    
    echo "👥 Account Status:"
    ACTIVE=$(jq '[.accounts[] | select(.status == "active")] | length' bot_tracking.json)
    RATE_LIMITED=$(jq '[.accounts[] | select(.status == "rate_limited")] | length' bot_tracking.json)
    ERROR=$(jq '[.accounts[] | select(.status == "error")] | length' bot_tracking.json)
    
    echo "   Active:        $ACTIVE"
    echo "   Rate Limited:  $RATE_LIMITED"
    echo "   Errors:        $ERROR"
    echo ""
    
    echo "🔥 Top 5 Performing Accounts:"
    jq -r '.accounts | to_entries | sort_by(.value.total_posts) | reverse | .[:5] | .[] | "   \(.key): \(.value.total_posts) posts, \(.value.total_comments) comments"' bot_tracking.json
    echo ""
    
    echo "📈 Rate Limit Status (Sample 5 accounts):"
    jq -r '.accounts | to_entries | .[:5] | .[] | "   \(.key): \(.value.rate_limit.remaining) remaining"' bot_tracking.json
    echo ""
    
    echo "⏰ Last Update: $(jq -r '.timestamp' bot_tracking.json)"
else
    echo "⚠️  No tracking file found yet. Bot may be starting..."
fi

echo ""
echo "=================================="
echo "Recent Log Activity (last 10 lines)"
echo "=================================="
if [ -f "enterprise_bot.log" ]; then
    tail -n 10 enterprise_bot.log
else
    echo "No log file found yet."
fi

echo ""
echo "=================================="
echo "Commands:"
echo "  Watch live: watch -n 5 './monitor_bot.sh'"
echo "  View logs:  tail -f enterprise_bot.log"
echo "  Stop bot:   pkill -f enterprise_reddit_bot.py"
echo "=================================="
