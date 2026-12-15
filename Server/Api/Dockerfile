# Build context: repository root (Directory.Packages.props and global.json live there).
FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS base
WORKDIR /app
ENV ASPNETCORE_URLS=http://+:80
# Memory (README, "Speicher"): one GC heap instead of one per core, which gives memory back to the
# system after a large batch; the hard limit (1.5 GiB, hex) only stops a runaway heap. glibc keeps up
# to eight malloc arenas per core for native allocations (librdkafka's threads); two are enough.
# The compose file may override each.
ENV DOTNET_gcServer=0 \
    DOTNET_GCConserveMemory=7 \
    DOTNET_GCHeapHardLimit=0x60000000 \
    MALLOC_ARENA_MAX=2
EXPOSE 80

FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

COPY ["global.json", "Directory.Build.props", "Directory.Packages.props", "./"]
COPY ["Server/Api/Api.csproj", "Server/Api/"]
COPY ["Packages/Directory.Build.props", "Packages/"]
COPY ["Packages/Contracts/Contracts.csproj", "Packages/Contracts/"]

RUN --mount=type=secret,id=nugetconfig \
    dotnet restore "Server/Api/Api.csproj" --configfile /run/secrets/nugetconfig

COPY Server/Api/ Server/Api/
COPY Packages/Contracts/ Packages/Contracts/

WORKDIR "/src/Server/Api"
RUN dotnet publish "Api.csproj" -c Release -o /app/publish --no-restore

FROM base AS final
WORKDIR /app
COPY --from=build /app/publish .
ENTRYPOINT ["dotnet", "Gaeco.EventRouter.Api.dll"]
