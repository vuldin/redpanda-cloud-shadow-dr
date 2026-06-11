FROM golang:1.25 AS build
ENV GOTOOLCHAIN=auto
WORKDIR /src
COPY go.mod .
COPY main.go .
RUN go mod tidy && CGO_ENABLED=0 go build -o /client .

FROM gcr.io/distroless/static-debian12
COPY --from=build /client /client
ENTRYPOINT ["/client"]
