using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using StackExchange.Redis;
using task_worker;
using task_worker.Workers;

var host = Host.CreateDefaultBuilder(args)
    .ConfigureServices((context, services) =>
    {
        // –егистраци€ Redis IConnectionMultiplexer (Singleton) Ч аналогично в основном проекте.
        var cfg = context.Configuration;
        var cs = cfg["Redis:ConnectionString"] ?? "localhost:6379";
        services.AddSingleton<IConnectionMultiplexer>(_ => ConnectionMultiplexer.Connect(cs));

        // –егистрируем диспетчер и фоновую службу, котора€ читает из очереди.
        services.AddSingleton<TaskDispatcher>();
        services.AddHostedService<WorkerBackgroundService>();

        // –егистраци€ конкретных workers Ч можно добавл€ть новые реализации.
        services.AddSingleton<ITaskWorker, EchoWorker>();
        services.AddSingleton<ITaskWorker, EmailWorker>();
    })
    .Build();

await host.RunAsync();
