# Ётап 1: сборка статического бинарника
FROM golang:1.23-alpine AS builder

RUN apk add --no-cache ca-certificates git

WORKDIR /app

#  ешируем зависимости
COPY go.mod go.sum* ./
RUN go mod download || true

#  опируем код и собираем
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o pipeline-app .

# Ётап 2: минимальный образ
FROM alpine:latest
RUN apk --no-cache add ca-certificates
WORKDIR /root/
COPY --from=builder /app/pipeline-app .
RUN chmod +x pipeline-app
CMD ["./pipeline-app"]
