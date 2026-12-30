FROM golang:1.26.2-alpine3.21 AS builder
LABEL org.opencontainers.image.source=https://github.com/ChenSir-git-hub/kcptun
ENV GO111MODULE=on CGO_ENABLED=0
WORKDIR /src
COPY . .
RUN VERSION=$(date -u +%Y%m%d) && \
	go build -mod=vendor -ldflags "-X main.VERSION=${VERSION} -s -w" -o /client github.com/xtaci/kcptun/client && \
	go build -mod=vendor -ldflags "-X main.VERSION=${VERSION} -s -w" -o /server github.com/xtaci/kcptun/server

FROM alpine:3.21
RUN apk add --no-cache iptables
COPY --from=builder /client /bin/
COPY --from=builder /server /bin/
EXPOSE 29900/udp
EXPOSE 12948
