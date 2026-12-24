FROM golang:alpine AS builder

WORKDIR /app
# Copy the go mod files and download dependencies
COPY api/go.mod api/go.sum ./api/
RUN cd api && go mod download

# Copy all project files
COPY . .

# Build static Go binary
WORKDIR /app/api
RUN CGO_ENABLED=0 go build -ldflags="-s -w" -o server .

# Start runtime container with Python 3.11 for bundled VStudy Gateway + static Go WingMan server
FROM python:3.11-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates tzdata && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Install VStudy Gateway Python dependencies
COPY vstudy/requirements.txt ./vstudy/requirements.txt
RUN pip install --no-cache-dir -r ./vstudy/requirements.txt

# Copy frontend assets, skill playbook, and VStudy gateway module
COPY --from=builder /app/index.html .
COPY --from=builder /app/style.css .
COPY --from=builder /app/app.js .
COPY --from=builder /app/WINGMAN_SKILL.md .
COPY --from=builder /app/vstudy ./vstudy
COPY --from=builder /app/start.sh ./start.sh
RUN chmod +x /app/start.sh && sed -i 's/\r$//' /app/start.sh

# Copy the static Go binary
COPY --from=builder /app/api/server ./api/server

WORKDIR /app
EXPOSE 8080

CMD ["/app/start.sh"]
