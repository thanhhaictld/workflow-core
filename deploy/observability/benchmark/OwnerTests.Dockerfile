# Builds from a git archive supplied as the Docker context. No checkout mutation.
FROM mcr.microsoft.com/dotnet/sdk:10.0
WORKDIR /src
COPY . .
RUN dotnet build WorkflowCore.slnx -c Release
ENTRYPOINT ["dotnet", "test", "tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/WorkflowCore.Scaling.PostgreSQL.Tests.csproj", "-c", "Release", "--no-build", "--logger", "trx;LogFileName=owner-recovery.trx"]
CMD ["--results-directory", "/results"]
