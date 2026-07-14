FROM python:3.12-slim

WORKDIR /srv

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY rates ./rates

# the api; worker and rates override this in docker-compose.yml
CMD ["uvicorn", "app.api:app", "--host", "0.0.0.0", "--port", "8000"]
