# syntax=docker/dockerfile:1

# --- Build stage: compile the release binary ---
FROM rust:1.90-bookworm AS builder
WORKDIR /app

# Copy the whole workspace and build the binary.
COPY . .
RUN cargo build --release --bin heddle

# --- Runtime stage: minimal image with just the binary ---
FROM debian:bookworm-slim AS runtime

# Run as a non-root user.
RUN useradd --system --uid 10001 --create-home heddle

COPY --from=builder /app/target/release/heddle /usr/local/bin/heddle

USER heddle
WORKDIR /home/heddle

EXPOSE 8080
ENTRYPOINT ["heddle"]
CMD ["run"]
