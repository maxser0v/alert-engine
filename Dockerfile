FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /alertengine .

FROM gcr.io/distroless/static-debian12
COPY --from=build /alertengine /alertengine
ENV DB_PATH=/data/alerts.db PORT=8080
VOLUME /data
EXPOSE 8080
ENTRYPOINT ["/alertengine", "serve"]
