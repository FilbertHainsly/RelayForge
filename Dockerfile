FROM golang:1.23 AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o /relayforge ./cmd/relayforge
FROM alpine:3.21
RUN apk add --no-cache ca-certificates && addgroup -S app && adduser -S -G app app && mkdir /data && chown app:app /data
COPY --from=build /relayforge /usr/local/bin/relayforge
USER app
ENV ADDR=0.0.0.0:8080 QUEUE_PATH=/data/queue.json
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/relayforge"]
