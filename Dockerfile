FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /relayd ./cmd/relayd

FROM gcr.io/distroless/static:nonroot
COPY --from=build /relayd /relayd
EXPOSE 7400 7401/udp 7402
USER nonroot
ENTRYPOINT ["/relayd"]
