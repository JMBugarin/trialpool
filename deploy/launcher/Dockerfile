# The launcher installer image: the static launcher alone. The template's init
# container runs `launcher install /.trialpool/launcher` from it (DESIGN.md,
# section 4). Build context: the directory that holds the binaries written by
# dev/launcher-build.sh.
FROM scratch
ARG TARGETARCH
COPY launcher-linux-${TARGETARCH} /launcher
USER 0:0
ENTRYPOINT ["/launcher"]
