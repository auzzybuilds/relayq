# syntax=docker/dockerfile:1

# ---- build stage ----
FROM golang:1.24-alpine AS build
WORKDIR /src
RUN apk add --no-cache ca-certificates
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/relayq-api ./cmd/relayq \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/relayq-worker ./cmd/worker \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/relayq-loadgen ./cmd/loadgen

# ---- runtime stage (non-root) ----
FROM alpine:3.21
RUN addgroup -S relayq && adduser -S -G relayq -H -h /app relayq
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /out/relayq-api /usr/local/bin/relayq-api
COPY --from=build /out/relayq-worker /usr/local/bin/relayq-worker
COPY --from=build /out/relayq-loadgen /usr/local/bin/relayq-loadgen
WORKDIR /app
USER relayq
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/relayq-api"]
