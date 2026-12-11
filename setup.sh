#!/usr/bin/env bash
# Run once. Needs .NET 10 SDK.
set -e
dotnet new sln -n StockAlert
dotnet new webapi -n Api -o src/Api -f net10.0
for p in OutboxWorker Engine Simulator; do dotnet new worker -n $p -o src/$p -f net10.0; done
dotnet new classlib -n Shared -o src/Shared -f net10.0
for p in Api OutboxWorker Engine Simulator; do
  dotnet add src/$p reference src/Shared
  dotnet add src/$p package StackExchange.Redis
done
dotnet sln add src/*/*.csproj
