# Builder
FROM docker.io/library/rust:1.98.1-slim-trixie@sha256:fce83543909cd5409924a61ce296bdf5bab0fca37f004c0f6c8ef6f4a37bbc59 AS builder
WORKDIR /build/

COPY . ./

RUN cargo build --locked --release

# Runner
FROM gcr.io/distroless/cc-debian13:nonroot@sha256:c1d567fe26771fdc8e105374fd74518b8c0b0835854e50002155f8bf0c5b3136 AS runner

ARG GIT_COMMIT
ENV GIT_COMMIT=$GIT_COMMIT
ENV PORT=4000

COPY --from=builder /build/target/release/events ./

EXPOSE 4000/tcp

CMD ["./events"]
