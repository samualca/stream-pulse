FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /pulse .
FROM scratch
COPY --from=build /pulse /pulse
USER 65532:65532
ENTRYPOINT ["/pulse"]
