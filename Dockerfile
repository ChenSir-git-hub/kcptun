FROM --platform=$BUILDPLATFORM golang:1.26-alpine3.25 AS builder
ARG TARGETOS
ARG TARGETARCH
ARG TARGETVARIANT
ENV GO111MODULE=on CGO_ENABLED=0
WORKDIR /src
COPY . .
RUN VERSION=$(date -u +%Y%m%d) && \
	GOOS="${TARGETOS:-$(go env GOOS)}" && \
	GOARCH="${TARGETARCH:-$(go env GOARCH)}" && \
	GOARM="" && \
	if [ "${GOARCH}" = "arm" ] && [ -n "${TARGETVARIANT}" ]; then GOARM="${TARGETVARIANT#v}"; fi && \
	GOOS="${GOOS}" GOARCH="${GOARCH}" GOARM="${GOARM}" \
		go build -mod=vendor -ldflags "-X main.VERSION=${VERSION} -s -w" -o /client github.com/xtaci/kcptun/client && \
	GOOS="${GOOS}" GOARCH="${GOARCH}" GOARM="${GOARM}" \
		go build -mod=vendor -ldflags "-X main.VERSION=${VERSION} -s -w" -o /server github.com/xtaci/kcptun/server

FROM alpine:3.25
LABEL org.opencontainers.image.source=https://github.com/ChenSir-git-hub/kcptun
RUN apk add --no-cache iptables
COPY --from=builder /client /bin/
COPY --from=builder /server /bin/
EXPOSE 29900/udp
EXPOSE 12948
