# -----------------------------------------------------------------------------
# Base image
# -----------------------------------------------------------------------------
FROM python:3.11-slim

# Prevent python from writing .pyc files and enable unbuffered logs
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

# -----------------------------------------------------------------------------
# Create non-root user
# -----------------------------------------------------------------------------
RUN addgroup --system appgroup \
    && adduser --system --ingroup appgroup --home /app appuser

# -----------------------------------------------------------------------------
# Workdir
# -----------------------------------------------------------------------------
WORKDIR /app

# -----------------------------------------------------------------------------
# Install runtime dependencies
# -----------------------------------------------------------------------------
COPY requirements.txt .

RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r requirements.txt

# -----------------------------------------------------------------------------
# Copy application
# -----------------------------------------------------------------------------
COPY ./app .

# Change ownership to non-root user
RUN chown -R appuser:appgroup /app

# Switch to non-root
USER appuser

# -----------------------------------------------------------------------------
# Runtime configuration
# -----------------------------------------------------------------------------
EXPOSE 8000

# Default port (can be overridden by env)
ENV UVICORN_PORT=8000

# -----------------------------------------------------------------------------
# Start server
# -----------------------------------------------------------------------------
CMD ["uvicorn", "pe:app", "--host", "0.0.0.0", "--port", "8000"]

