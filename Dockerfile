# syntax=docker/dockerfile:1

FROM golang:1.24-alpine AS build
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/streamlet-web ./cmd/streamlet-web

FROM alpine:3.21
RUN addgroup -S streamlet && adduser -S -G streamlet streamlet \
    && apk add --no-cache ca-certificates tzdata

COPY --from=build /out/streamlet-web /usr/local/bin/streamlet-web

USER streamlet:streamlet
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/streamlet-web"]
