FROM python:3.11-slim

# Set working directory inside the container
WORKDIR /app

# Copy requirements first - separate layer so Docker caches it.
# If only app code changes (not requirements), this layer is reused
# and pip install is skipped on rebuild. Much faster iteration.
COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

# Copy the consumer service code
COPY . .

# shared/schemas are injected at runtime via the volume mount in docker-compose.yml

# Run as non-root user for security
RUN adduser --disabled-password --gecos "" appuser && chown -R appuser /app
USER appuser

# Expose the port uvicorn will listen on
EXPOSE 8001

# Start the FastAPI app
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8001"]