# syntax=docker/dockerfile:1

FROM rust:1-bookworm AS rust-builder
WORKDIR /src/libs/smartturn
COPY libs/smartturn/Cargo.toml libs/smartturn/Cargo.lock ./
COPY libs/smartturn/src ./src
RUN cargo build --release --locked

FROM golang:1.27.2-bookworm AS go-builder
WORKDIR /src
COPY . .
# Build with -tags smartturn_external so the container binary does not embed
# the native library or ONNX model; both are loaded from disk at runtime.
RUN cd examples/voice-bot && \
    CGO_ENABLED=0 GOOS=linux go build -tags smartturn_external -trimpath -ldflags="-s -w" -o /out/pipego-voice-bot .

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=go-builder /out/pipego-voice-bot /usr/local/bin/pipego-voice-bot
COPY --from=rust-builder /src/libs/smartturn/target/release/libpipego_smartturn.so /usr/local/lib/libpipego_smartturn.so
COPY libs/smartturn/go/assets/smart-turn-v3.2-cpu.onnx /usr/local/share/pipego/smart-turn-v3.2-cpu.onnx

ENV PIPEGO_SMARTTURN_LIB_PATH=/usr/local/lib/libpipego_smartturn.so
ENV PIPEGO_SMARTTURN_MODEL_PATH=/usr/local/share/pipego/smart-turn-v3.2-cpu.onnx

EXPOSE 7860
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/pipego-voice-bot"]
