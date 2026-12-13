# syntax=docker/dockerfile:1
FROM rust:1.96.1-alpine AS build
RUN apk add --no-cache build-base file perl
WORKDIR /src
COPY . .
# Register the deployment helper as an auto-discovered example in the build context.
COPY deploy/compose/qdp-container.rs crates/qdp/examples/qdp-container.rs
ENV CARGO_PROFILE_RELEASE_STRIP=symbols \
    CARGO_PROFILE_RELEASE_OPT_LEVEL=s \
    CARGO_PROFILE_RELEASE_LTO=thin \
    RUSTFLAGS="-C target-feature=+crt-static"
RUN target="$(rustc -vV | sed -n 's/^host: //p')" \
    && cargo build --locked --release --target "$target" -p qdp-exec --lib \
    && cargo build --locked --release --target "$target" -p qdp --bin qdp --example qdp-container \
    && file target/"$target"/release/qdp target/"$target"/release/examples/qdp-container > /tmp/binaries \
    && test "$(grep -c 'statically linked\|static-pie linked' /tmp/binaries)" -eq 2 \
    && install -Dm755 target/"$target"/release/qdp /out/qdp \
    && install -Dm755 target/"$target"/release/examples/qdp-container /out/qdp-container \
    && mkdir -p /out/state/warehouse /out/state/spill

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/qdp /usr/local/bin/qdp
COPY --from=build /out/qdp-container /usr/local/bin/qdp-container
COPY --chown=65532:65532 --from=build /out/state/ /var/lib/qdp/
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/qdp"]
CMD ["--help"]
