# One image with every Ether binary, built with the relational backend (DataFusion); docker-compose.yml runs it with different commands.
FROM rust:1-bookworm AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked --features etherd/relational,ether-registry/relational --bin etherd --bin ether-registry --bin ether --example mock_ecom --example mock_inventory \
 && mkdir /out \
 && cp target/release/etherd target/release/ether-registry target/release/ether target/release/examples/mock_ecom target/release/examples/mock_inventory /out/

FROM debian:bookworm-slim
RUN useradd --system --create-home ether \
 && mkdir -p /var/cache/ether && chown ether /var/cache/ether
COPY --from=build /out/ /usr/local/bin/
# The demo namespaces that the `seed` service publishes.
COPY crates/etherd/tests/catalog /demo/commerce
COPY crates/etherd/tests/pilot /demo/inventory
COPY crates/etherd/tests/storefront /demo/storefront
COPY crates/etherd/tests/checkout /demo/checkout
COPY crates/etherd/tests/finance /demo/finance
COPY crates/etherd/tests/analytics /demo/analytics
USER ether
