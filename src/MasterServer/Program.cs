using MasterServer.Core;
using MasterServer.Services;

// ─────────────────────────────────────────────
//  Разбор аргументов командной строки
//  Использование: MasterServer [port]
//  Пример:        MasterServer 5000
// ─────────────────────────────────────────────
int port = 5000;
if (args.Length > 0 && int.TryParse(args[0], out var p))
    port = p;

Console.WriteLine("╔══════════════════════════════════════╗");
Console.WriteLine("║     MAP-REDUCE  MASTER SERVER        ║");
Console.WriteLine("╚══════════════════════════════════════╝");
Console.WriteLine($"Запуск на порту {port}...");
Console.WriteLine("Нажмите Ctrl+C для остановки.");
Console.WriteLine();

var builder = WebApplication.CreateBuilder(args);

// Указываем адрес явно, чтобы не зависеть от launchSettings
builder.WebHost.UseUrls($"http://0.0.0.0:{port}");

// Логирование
builder.Logging
    .ClearProviders()
    .AddConsole();

// Сервисы
builder.Services.AddGrpc();
builder.Services.AddSingleton<JobManager>();
builder.Services.AddSingleton<WorkerRegistry>();

var app = builder.Build();

// Маршрут для gRPC
app.MapGrpcService<MasterGrpcService>();

// Простой HTTP GET для проверки работоспособности
app.MapGet("/", () =>
    "Master Server работает. Для gRPC-взаимодействия используйте совместимый клиент.");

app.Run();
