FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
ENV CGO_ENABLED=0
RUN go build -trimpath -o /bin/stocktrail ./cmd/api && \
    go build -trimpath -o /bin/rush ./cmd/rush

FROM alpine:3.23
COPY --from=build /bin/stocktrail /api
COPY --from=build /bin/rush /rush
USER 65532:65532
ENV ADDR=:8080
EXPOSE 8080
CMD ["/api"]
