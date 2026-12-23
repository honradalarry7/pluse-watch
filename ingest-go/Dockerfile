FROM golang:1.17-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY *.go ./
RUN go mod tidy && CGO_ENABLED=0 go build -o /ingest .

FROM alpine:3.15
COPY --from=build /ingest /ingest
EXPOSE 2112
ENTRYPOINT ["/ingest"]
