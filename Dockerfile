# MinIO server, built from source.
#
# Why build from source: MinIO OSS is archived. The prebuilt `minio/minio`
# images are gone from Docker Hub / quay.io and dl.min.io downloads return
# 410, so there is no pullable image or binary left. The source tree is still
# on GitHub, so this file compiles the pinned commit itself.
#   repo:   https://github.com/minio/minio
#   commit: 7aac2a2c5b7c882e68c1ce017d8256be2feea27f (go 1.24.0 per go.mod)

# ---------------------------------------------------------------- build stage
FROM docker.io/library/golang:1.24-alpine AS build

# git for the clone; ca-certificates so the go module proxy can be reached over TLS.
RUN apk add --no-cache git ca-certificates

# Full clone + checkout of the pinned commit. A shallow clone cannot check out
# an arbitrary commit without fetching it first, so a full clone keeps this
# step simple and deterministic (same commit every build).
RUN git clone https://github.com/minio/minio /src \
 && git -C /src checkout 7aac2a2c5b7c882e68c1ce017d8256be2feea27f

# Mirrors the upstream Makefile's build invocation. `make build` is avoided on
# purpose: it also runs checks/tests and writes artifacts into $PWD.
RUN cd /src \
 && CGO_ENABLED=0 go build -tags kqueue -trimpath -o /out/minio .

# -------------------------------------------------------------- runtime stage
FROM docker.io/library/alpine:3.21

# tzdata for correct timestamps in logs/console, ca-certificates for outbound TLS.
RUN apk add --no-cache ca-certificates tzdata \
 && addgroup -g 1000 minio \
 && adduser -D -u 1000 -G minio -s /sbin/nologin minio \
 && mkdir -p /data \
 && chown minio:minio /data

COPY --from=build /out/minio /usr/local/bin/minio

# Default credentials — override at runtime (e.g. -e MINIO_ROOT_USER=...).
ENV MINIO_ROOT_USER=minioadmin \
    MINIO_ROOT_PASSWORD=minioadmin

# 9000 = S3 API, 9001 = web console.
EXPOSE 9000 9001

VOLUME ["/data"]

USER minio

# busybox wget is available in alpine; no extra client needed.
HEALTHCHECK --interval=30s --timeout=5s --retries=3 --start-period=10s \
  CMD wget -q -O /dev/null http://127.0.0.1:9000/minio/health/live || exit 1

ENTRYPOINT ["minio"]
CMD ["server", "/data", "--console-address", ":9001"]
