# Контекст сборки — корень репозитория (нужен общий проект Common)
FROM mcr.microsoft.com/dotnet/sdk:8.0 AS build
WORKDIR /src
COPY src/Common/Common.csproj src/Common/
COPY src/PaymentsService/PaymentsService.csproj src/PaymentsService/
RUN dotnet restore src/PaymentsService/PaymentsService.csproj
COPY src/Common src/Common
COPY src/PaymentsService src/PaymentsService
RUN dotnet publish src/PaymentsService/PaymentsService.csproj -c Release -o /app --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:8.0
WORKDIR /app
COPY --from=build /app .
ENV ASPNETCORE_URLS=http://+:8080
EXPOSE 8080
ENTRYPOINT ["dotnet", "PaymentsService.dll"]
