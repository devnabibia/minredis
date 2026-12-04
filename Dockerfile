FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/minredis .

FROM alpine:3.21
RUN addgroup -S minredis && adduser -S -G minredis minredis
WORKDIR /app
COPY --from=build /out/minredis /usr/local/bin/minredis
RUN mkdir -p /data && chown minredis:minredis /data
USER minredis
EXPOSE 6380
VOLUME ["/data"]
ENTRYPOINT ["minredis"]
CMD ["-addr", "0.0.0.0:6380", "-aof", "/data/appendonly.aof", "-fsync", "everysec"]
