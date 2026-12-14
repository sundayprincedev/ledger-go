FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/ledger ./cmd/ledger

FROM gcr.io/distroless/static-debian12
WORKDIR /app
COPY --from=build /out/ledger /app/ledger
COPY internal/data/seed.json /app/seed.json
EXPOSE 8080
ENTRYPOINT ["/app/ledger", "-serve", "-data", "/data", "-seed", "/app/seed.json"]
