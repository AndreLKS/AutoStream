# syntax=docker/dockerfile:1

FROM golang:1.26-alpine AS builder
ARG SERVICE

WORKDIR /src
RUN apk add --no-cache ca-certificates git

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build \
    -trimpath \
    -ldflags="-s -w" \
    -o /out/service ./cmd/${SERVICE}

FROM alpine:3.21
RUN apk add --no-cache ca-certificates tzdata && \
    adduser -D -u 10001 autostream

COPY --from=builder /out/service /usr/local/bin/service

USER autostream
ENTRYPOINT ["/usr/local/bin/service"]
