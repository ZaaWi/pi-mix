FROM --platform=$BUILDPLATFORM golang:1.26-alpine AS builder
ARG TARGETOS TARGETARCH
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -o bridge

FROM alpine:3.21
RUN apk add --no-cache avrdude
COPY --from=builder /app/bridge /bridge
CMD ["/bridge"]
