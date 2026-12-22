FROM golang:1.27.4-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /monitor .
FROM alpine:3.23
COPY --from=build /monitor /usr/bin/monitor
USER 65532
ENTRYPOINT ["/usr/bin/monitor"]
