# syntax=docker/dockerfile:1

FROM golang:1.27.2-alpine AS builder
WORKDIR /src
COPY . .
RUN cd examples/voice-bot && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/pipego-voice-bot .

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /out/pipego-voice-bot /usr/local/bin/pipego-voice-bot
EXPOSE 7860
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/pipego-voice-bot"]
