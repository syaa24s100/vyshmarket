# Контекст сборки — корень репозитория (нужен общий проект Common)
FROM mcr.microsoft.com/dotnet/sdk:8.0 AS build
WORKDIR /src
COPY src/Common/Common.csproj src/Common/
COPY src/OrdersService/OrdersService.csproj src/OrdersService/
RUN dotnet restore src/OrdersService/OrdersService.csproj
COPY src/Common src/Common
COPY src/OrdersService src/OrdersService
RUN dotnet publish src/OrdersService/OrdersService.csproj -c Release -o /app --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:8.0
WORKDIR /app
COPY --from=build /app .
ENV ASPNETCORE_URLS=http://+:8080
EXPOSE 8080
ENTRYPOINT ["dotnet", "OrdersService.dll"]
