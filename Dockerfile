# This Dockerfile is infused with magic to speedup the build.
# In particular, it requires built binaries to be present (see COPY directive).

FROM gcr.io/distroless/cc-debian12:latest@sha256:e5d81ddde149641e2a9ba55be4545bc125c67de07508b03ba4c22e6eb0ded5aa
ARG TARGETARCH
ARG COMPONENT
ARG FEATURE
COPY --chmod=755 /artifacts/binaries-$TARGETARCH$FEATURE/$COMPONENT /usr/local/bin/samply
ENTRYPOINT [ "/usr/local/bin/fhir2sql" ]
