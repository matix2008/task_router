using System.Text.Json; // JSON (сериализаци€/десериализаци€) дл€ работы с payload
using Microsoft.Extensions.Configuration; // доступ к конфигурации (appsettings, env vars)
using Microsoft.Extensions.DependencyInjection; // расширени€ дл€ регистрации сервисов в DI
using Microsoft.Extensions.Hosting; // Generic Host и BackgroundService
using StackExchange.Redis; // клиент дл€ Redis
using task_worker; // пространство имЄн проекта воркера
using task_worker.Workers; // пространство имЄн с реализаци€ми worker'ов

// —оздаЄм Generic Host дл€ фоновой службы Ч даЄт конфигурацию, логирование и DI-контейнер.
var host = Host.CreateDefaultBuilder(args)
    // явно добавл€ем локальные appsettings файлы из каталога проекта воркера.
    .ConfigureAppConfiguration((hostCtx, config) =>
    {
        // Ѕазовый файл appsettings.json (не об€зателен, optional: true)
        config.AddJsonFile("appsettings.json", optional: true, reloadOnChange: true);
        // ‘айл appsettings.{Environment}.json, например appsettings.Development.json
        config.AddJsonFile($"appsettings.{hostCtx.HostingEnvironment.EnvironmentName}.json", optional: true, reloadOnChange: true);
    })
    // –егистрируем сервисы в DI-контейнере
    .ConfigureServices((context, services) =>
    {
        // ѕолучаем IConfiguration из контекста дл€ чтени€ настроек
        var cfg = context.Configuration;

        // —читываем строку подключени€ к Redis из конфигурации (или используем localhost)
        var cs = cfg["Redis:ConnectionString"] ?? "localhost:6379";

        // –егистрируем ConnectionMultiplexer как Singleton Ч один экземпл€р на приложение
        services.AddSingleton<IConnectionMultiplexer>(_ => ConnectionMultiplexer.Connect(cs));

        // –егистрируем диспетчер задач Ч отвечает за выбор конкретного worker'а
        services.AddSingleton<TaskDispatcher>();

        // –егистрируем фоновую службу, котора€ будет читать задачи из очереди
        services.AddHostedService<WorkerBackgroundService>();

        // –егистрируем конкретные реализации worker'ов (пример: Echo и Email)
        services.AddSingleton<ITaskWorker, EchoWorker>();
        services.AddSingleton<ITaskWorker, EmailWorker>();

        // –егистрируем универсальный PendingReclaimer дл€ обработки зависших записей (XPENDING/XCLAIM)
        services.AddHostedService<PendingReclaimer>();
    })
    // —троим хост с указанной конфигурацией и зарегистрированными сервисами
    .Build();

// «апускаем хост; этот вызов блокирует текущий поток до остановки приложени€.
await host.RunAsync();
