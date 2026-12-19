FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY pkg ./pkg
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /kvstore ./cmd/kvstore
# Copied below so that a new volume mounted at /data belongs to the kvstore user
RUN mkdir /data

# No shell or package manager, and not root (user 65532)
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /kvstore /kvstore
COPY --from=build --chown=65532:65532 /data /data
COPY config.yaml /etc/kvstore/config.yaml
ENV CONFIG_PATH=/etc/kvstore/config.yaml DATA_DIR=/data
VOLUME /data
EXPOSE 8080 9090
ENTRYPOINT ["/kvstore"]
