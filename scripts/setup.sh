#!/bin/bash
# POC: Auto-Recovery Testing
# Setup script - Initialize POC environment

set -e

echo "🚀 Setting up POC environment..."

# Create data directory for SQLite
echo "📁 Creating data directory..."
mkdir -p data

# Create results directory for test outputs
echo "📁 Creating results directory..."
mkdir -p results

# Copy environment file if not exists
if [ ! -f .env ]; then
    echo "📝 Creating .env from .env.example..."
    cp .env.example .env
fi

# Build Docker images
echo "🐳 Building Docker images..."
docker-compose build

echo "✅ Setup complete!"
echo ""
echo "Next steps:"
echo "  1. Start services: docker-compose up -d"
echo "  2. Check logs: docker-compose logs -f"
echo "  3. Submit test job: ./scripts/test_normal.sh"
echo "  4. View results: ./scripts/check_status.sh"
