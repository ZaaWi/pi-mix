FROM --platform=$BUILDPLATFORM golang:1.26-alpine AS builder
ARG TARGETOS TARGETARCH
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -o ir-agent

FROM alpine:3.21
RUN apk add --no-cache ca-certificates
COPY --from=builder /app/ir-agent /ir-agent
CMD ["/ir-agent"]
