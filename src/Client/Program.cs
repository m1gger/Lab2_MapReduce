using ClientApp;
using Microsoft.Extensions.Logging;

// ─────────────────────────────────────────────────────────────────
//  Использование:
//    Client <textFile> <masterAddress> [numChunks] [logFile]
//
//  Пример:
//    Client input.txt http://localhost:5000 4 client.log
// ─────────────────────────────────────────────────────────────────
Console.WriteLine("╔══════════════════════════════════════╗");
Console.WriteLine("║     MAP-REDUCE  CLIENT               ║");
Console.WriteLine("╚══════════════════════════════════════╝");

string textFile, masterAddress, logFile;
int    numChunks;

if (args.Length >= 2)
{
    textFile      = args[0];
    masterAddress = args[1];
    numChunks     = args.Length >= 3 && int.TryParse(args[2], out var nc) ? nc : 4;
    logFile       = args.Length >= 4 ? args[3] : "client.log";
}
else
{
    Console.Write("Путь к текстовому файлу: ");
    textFile = Console.ReadLine()?.Trim() ?? "input.txt";

    Console.Write("Адрес Master (по умолчанию http://localhost:5000): ");
    var addr = Console.ReadLine()?.Trim();
    masterAddress = string.IsNullOrEmpty(addr) ? "http://localhost:5000" : addr;

    Console.Write("Количество чанков (по умолчанию 4): ");
    var chunksInput = Console.ReadLine()?.Trim();
    numChunks = int.TryParse(chunksInput, out var n) ? n : 4;

    Console.Write("Файл лога (по умолчанию client.log): ");
    var lf = Console.ReadLine()?.Trim();
    logFile = string.IsNullOrEmpty(lf) ? "client.log" : lf;
}

Console.WriteLine();

if (!File.Exists(textFile))
{
    Console.Error.WriteLine($"Файл не найден: {textFile}");
    return;
}

using var loggerFactory = LoggerFactory.Create(b =>
    b.AddConsole().SetMinimumLevel(LogLevel.Information));
var logger = loggerFactory.CreateLogger<MasterClientService>();

var clientId      = $"client-{Guid.NewGuid().ToString("N")[..6]}";
using var service = new MasterClientService(clientId, masterAddress, logFile, logger);

try
{
    var text = await File.ReadAllTextAsync(textFile);
    Console.WriteLine($"Прочитан файл: {textFile} ({text.Length} символов)");

    // Отправка задания
    var jobId = await service.SubmitJobAsync(text, numChunks);
    Console.WriteLine($"Задание отправлено. ID: {jobId}");
    Console.WriteLine("Ожидание результата...");

    // Ожидание завершения
    var result = await service.WaitForResultAsync(jobId);

    // Вывод результатов
    Console.WriteLine();
    Console.WriteLine("╔══════════════════════════════════════╗");
    Console.WriteLine("║          РЕЗУЛЬТАТ ПОДСЧЁТА          ║");
    Console.WriteLine("╚══════════════════════════════════════╝");
    Console.WriteLine($"Уникальных слов: {result.WordCounts.Count}");
    Console.WriteLine();
    Console.WriteLine($"{"Слово",-25} {"Кол-во",8}");
    Console.WriteLine(new string('─', 35));

    foreach (var wc in result.WordCounts.Take(30))
        Console.WriteLine($"{wc.Word,-25} {wc.Count,8}");

    if (result.WordCounts.Count > 30)
        Console.WriteLine($"  ... и ещё {result.WordCounts.Count - 30} слов");

    Console.WriteLine();
    Console.WriteLine($"Лог сохранён в: {logFile}");
}
catch (Exception ex)
{
    Console.Error.WriteLine($"\nОшибка: {ex.Message}");
    Environment.Exit(1);
}
