# One image for the API (+ built dashboard) and the Kafka processor. Build context: repo root.
FROM node:22-slim AS web
WORKDIR /web
COPY dashboard/package.json dashboard/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY dashboard/ ./
RUN npm run build

FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY common/ common/
COPY api/ api/
COPY analytics/ analytics/
COPY ml/ ml/
COPY monitoring/ monitoring/
COPY processor/ processor/
COPY simulator/ simulator/
COPY sql/ sql/
COPY --from=web /web/dist dashboard/dist
RUN useradd -r -u 10001 app && mkdir -p data models && chown app data models
USER app
