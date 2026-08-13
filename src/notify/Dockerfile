# SPDX-License-Identifier: Apache-2.0

FROM --platform=${BUILDPLATFORM} mcr.microsoft.com/dotnet/sdk:10.0 AS builder
ARG TARGETARCH
ARG BUILD_CONFIGURATION=Release
WORKDIR /src
COPY ["/src/notify/", "Notify/"]
RUN dotnet restore "./Notify/Notify.csproj" -r linux-$TARGETARCH
WORKDIR "/src/Notify"

RUN dotnet publish "./Notify.csproj" -r linux-$TARGETARCH -c $BUILD_CONFIGURATION -o /app/publish /p:UseAppHost=false

# -----------------------------------------------------------------------------

FROM mcr.microsoft.com/dotnet/runtime:10.0
USER app
WORKDIR /app
COPY --from=builder /app/publish .

ENTRYPOINT ["dotnet", "Notify.dll"]
