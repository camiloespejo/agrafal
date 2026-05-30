#!/bin/bash

# 1. Start Trunk in the background
echo "🚀 Starting Yew Frontend..."
trunk serve &
FRONTEND_PID=$!

2. Start the Backend Server in the foreground
echo "⚙️ Starting Backend Server..."
cargo run --features backend --bin agrafal

# 3. If you stop the backend (Ctrl+C), clean up the frontend background process
echo ""
echo "💡 Workflows completed. Frontend is still running on http://localhost:8080"
echo "👉 Press [ENTER] or Ctrl+C to stop everything..."
read -r # This blocks the script and waits for you to press Enter

# 4. Clean up the frontend background process when exiting
lazy_cleanup() {
    echo "Stopping frontend (PID: $FRONTEND_PID)..."
    kill $FRONTEND_PID 2>/dev/null
}
trap lazy_cleanup EXIT