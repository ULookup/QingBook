# Build context is bin/ (make linux). Each image contains one entrypoint.
FROM scratch
ARG SERVICE
COPY ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY ${SERVICE} /service
USER 65532:65532
ENTRYPOINT ["/service"]
HEALTHCHECK --start-period=20s --interval=10s --timeout=3s --retries=6 CMD ["/service","health"]
