FROM golang:1.23.6-alpine AS builder
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/gateway ./cmd/gateway

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /out/gateway /gateway
COPY --from=builder /src/config/routes.example.json /config/routes.example.json
EXPOSE 8080
USER 65532:65532
ENTRYPOINT ["/gateway", "-config", "/config/routes.example.json"]
