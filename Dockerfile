# syntax=docker/dockerfile:1.7

FROM --platform=$BUILDPLATFORM golang:1.26.12 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG TARGETOS TARGETARCH
# Static, because chunkdb-backup and chunkdb-restore run in the image of the server.
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags=-s -o /out/chunkdb-backup ./cmd/backup \
 && CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags=-s -o /out/chunkdb-restore ./cmd/restore \
 && CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags=-s -o /out/chunkdb-operator ./cmd/operator

FROM scratch
COPY --from=build /out/ /
USER 999:999
