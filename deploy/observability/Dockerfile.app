# One build recipe for the standalone Hub or DB-free remote worker.
FROM --platform=$BUILDPLATFORM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY . .
ARG PROJECT
RUN --mount=type=secret,id=build_dns,target=/etc/resolv.conf \
    test -n "$PROJECT" && dotnet publish "$PROJECT" -c Release -o /out /p:UseAppHost=false

FROM mcr.microsoft.com/dotnet/aspnet:10.0
ARG VERSION=dev
LABEL org.opencontainers.image.source="https://github.com/thanhhaictld/outpost-oss" \
      org.opencontainers.image.version="$VERSION"
WORKDIR /app
COPY --from=build /out ./
USER app
ENTRYPOINT ["dotnet"]

# Default to the standalone Hub; other applications override CMD.
CMD ["WorkflowCore.Hub.Server.dll"]
