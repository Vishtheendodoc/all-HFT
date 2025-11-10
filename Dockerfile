FROM python:3.11-slim

WORKDIR /app

# Install git because we will commit & push backups
RUN apt-get update && apt-get install -y git && rm -rf /var/lib/apt/lists/*

# Copy files
COPY . /app

# Install python deps
RUN pip install --upgrade pip
RUN pip install -r requirements.txt

# Create backups directory
RUN mkdir -p backups

# Expose port used by uvicorn
EXPOSE 8000

# Use uvicorn to run FastAPI app
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
