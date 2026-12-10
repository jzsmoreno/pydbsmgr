# check=skip=FromPlatformFlagConstDisallowed,SecretsUsedInArgOrEnv
# (both findings are intentional: SQL Server publishes linux/amd64 images only,
#  and MSSQL_SA_PASSWORD is a throwaway test password required by the image)
#
# Official Microsoft SQL Server image for local tests.
#
# SQL Server container images are published for linux/amd64 only (Microsoft does
# not ship arm64 images and does not support Rosetta/QEMU emulation). Pinning the
# platform explicitly keeps `docker build` working out of the box on:
#   - x86-64 Linux hosts / GitHub Actions ubuntu-latest (pin is a no-op),
#   - Apple Silicon (arm64 macOS) through Docker Desktop's "Use Rosetta for
#     x86_64/amd64 emulation" (or a QEMU/binfmt enabled daemon),
#   - arm64 Linux hosts with binfmt/QEMU registered.
FROM --platform=linux/amd64 mcr.microsoft.com/mssql/server:2022-latest

# SQL Server 2022 requires MSSQL_SA_PASSWORD (the SA_PASSWORD variable used by
# SQL Server 2017/2019 images is deprecated). Override it at build time instead
# of editing this file:
#   docker build --build-arg MSSQL_SA_PASSWORD='MyStr0ng!Pass' -t pydbsmgr-mssql .
ARG MSSQL_SA_PASSWORD=vSk60DcYRU

ENV ACCEPT_EULA=Y \
    MSSQL_PID=Developer \
    MSSQL_SA_PASSWORD=${MSSQL_SA_PASSWORD}

# SQL Server port inside the container (host mapping is chosen at `docker run`)
EXPOSE 1433

# Start SQL Server (the base image already runs as the unprivileged `mssql` user)
CMD ["/opt/mssql/bin/sqlservr"]

