FROM golang:1.23 AS build
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 go build -o /gonet-monitor ./cmd/gonet-monitor

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /gonet-monitor /gonet-monitor
EXPOSE 9000/tcp 9001/udp
ENTRYPOINT ["/gonet-monitor"]
