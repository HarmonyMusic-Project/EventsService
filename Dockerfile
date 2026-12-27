# Builder
FROM docker.io/library/rust:1.98.1-slim-trixie@sha256:fce83543909cd5409924a61ce296bdf5bab0fca37f004c0f6c8ef6f4a37bbc59 AS builder
WORKDIR /build/

COPY . ./

# CI mounts a cached target folder here, so only our own code is compiled when the dependencies did not change.
# The binary is copied out of it, and our own crates are removed so that the cache holds dependencies only.
RUN cargo build --locked --release && \
    mkdir /out && cp target/release/events /out/ && \
    cargo clean --release -p harmony-events

# Runner
FROM gcr.io/distroless/cc-debian13:nonroot@sha256:c1d567fe26771fdc8e105374fd74518b8c0b0835854e50002155f8bf0c5b3136 AS runner

ARG GIT_COMMIT
ENV GIT_COMMIT=$GIT_COMMIT
ENV PORT=4000

COPY --from=builder /out/events ./

EXPOSE 4000/tcp

CMD ["./events"]
