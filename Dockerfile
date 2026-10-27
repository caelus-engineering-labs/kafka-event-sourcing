FROM golang:1.27.1-alpine AS build
ENV CGO_ENABLED=0
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN go vet ./... && go test ./... && go build -o /salaries .

# A static binary needs nothing else: no shell, no OS, nothing to patch.
FROM scratch
COPY --from=build /salaries /salaries
ENTRYPOINT ["/salaries"]
