FROM golang:1.27.1-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN CGO_ENABLED=0 go build -o /event-sourcing .

# A static binary needs nothing else: no shell, no OS, nothing to patch.
FROM scratch
COPY --from=build /event-sourcing /event-sourcing
ENTRYPOINT ["/event-sourcing"]
