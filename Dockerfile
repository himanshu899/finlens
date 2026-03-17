FROM python:3.11-slim

WORKDIR /app

# Install system dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    libpq-dev \
    && rm -rf /var/lib/apt/lists/*

# Install Python dependencies
COPY pyproject.toml .
RUN pip install --no-cache-dir -e ".[dev]"

# Copy application code
COPY market_data/ market_data/
COPY alembic/ alembic/
COPY alembic.ini .

# Run Alembic migrations then start the service
CMD ["sh", "-c", "alembic upgrade head && uvicorn market_data.main:app --host 0.0.0.0 --port 8000"]
