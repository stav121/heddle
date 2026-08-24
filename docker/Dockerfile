# syntax=docker/dockerfile:1

# --- UI build: compile the SvelteKit dashboard to static assets ---
FROM node:22-bookworm AS ui
WORKDIR /ui
COPY ui/package.json ui/package-lock.json ./
RUN npm ci
COPY ui/ ./
RUN npm run build

# --- Rust build: compile the release binary with the UI embedded ---
FROM rust:1.90-bookworm AS builder
WORKDIR /app
COPY . .
# Bring in the freshly built UI so rust-embed can bake it into the binary.
COPY --from=ui /ui/build ./ui/build
RUN cargo build --release -p heddle-server --features embed-ui

# --- Runtime: minimal image with just the binary ---
FROM debian:bookworm-slim AS runtime

# Run as a non-root user.
RUN useradd --system --uid 10001 --create-home heddle

COPY --from=builder /app/target/release/heddle /usr/local/bin/heddle

USER heddle
WORKDIR /home/heddle

# Bind on all interfaces inside the container.
ENV HEDDLE_ADDR=0.0.0.0:8080
EXPOSE 8080
ENTRYPOINT ["heddle"]
CMD ["run"]
