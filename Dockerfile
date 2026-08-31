FROM golang:1.23-bookworm AS build
WORKDIR /src
COPY go.mod go.sum* ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o /electric-sync ./cmd/electric-sync
RUN mkdir -p /runtime/app/bin /runtime/app/persistent && \
    cp /electric-sync /runtime/app/bin/entrypoint && \
    chown -R 65532:65532 /runtime/app

FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /app
COPY --from=build --chown=65532:65532 /runtime/app /app
EXPOSE 3000
HEALTHCHECK --start-period=10s CMD ["/app/bin/entrypoint", "healthcheck"]
ENTRYPOINT ["/app/bin/entrypoint"]
CMD ["start"]
