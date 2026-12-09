FROM golang:1.24-alpine AS build
WORKDIR /build
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN go test ./... && CGO_ENABLED=0 go build -o /simulator .

FROM alpine:3.23
COPY --from=build /simulator /usr/local/bin/simulator
USER 10001:10001
ENTRYPOINT ["simulator"]
