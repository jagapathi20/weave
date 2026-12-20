# Two stages: build with the full Go toolchain, run from a minimal image.

FROM golang:1.26 AS build
WORKDIR /src
# Dependencies first, in their own layer: rebuilt only when go.mod/go.sum change.
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# CGO off: a fully static binary that runs on an image with no C library.
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /weave .

# distroless/static: no shell or package manager, just CA certificates (needed
# for TLS to Upstash, Neon and R2) and timezone data. :nonroot runs as an
# unprivileged user.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /weave /weave
# Render sets PORT (10000 by default); main.go falls back to 8080.
EXPOSE 8080
ENTRYPOINT ["/weave"]
