using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace task_worker
{
    /// <summary>
    /// Фоновая служба, которая опрашивает входную Redis-очередь, разбирает задачу,
    /// отправляет её в TaskDispatcher и кладёт результат в исходящую очередь.
    /// Простая реализация с polling-ом — можно заменить на блокирующий BRPOP при необходимости.
    /// </summary>
    public sealed class WorkerBackgroundService : BackgroundService
    {
        private readonly ILogger<WorkerBackgroundService> _logger;
        private readonly IConnectionMultiplexer _redis;
        private readonly TaskDispatcher _dispatcher;
        private readonly string _incomingKey;
        private readonly string _outgoingKey;
        private readonly TimeSpan _pollDelay = TimeSpan.FromSeconds(1);

        public WorkerBackgroundService(
            ILogger<WorkerBackgroundService> logger,
            IConnectionMultiplexer redis,
            TaskDispatcher dispatcher,
            IConfiguration config)
        {
            _logger = logger;
            _redis = redis;
            _dispatcher = dispatcher;

            _incomingKey = config["Redis:QueueKey"] ?? "tasks:incoming";
            _outgoingKey = config["Redis:OutgoingQueueKey"] ?? "tasks:outgoing";
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            var db = _redis.GetDatabase();

            _logger.LogInformation("WorkerBackgroundService started. Incoming={Incoming}, Outgoing={Outgoing}", _incomingKey, _outgoingKey);

            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    // Забираем элемент справа (FIFO вместе с ListLeftPush используемый в основном сервисе).
                    var json = await db.ListRightPopAsync(_incomingKey);

                    if (json.IsNullOrEmpty)
                    {
                        // Пауза между итерациями, чтобы не перегружать CPU/Redis.
                        await Task.Delay(_pollDelay, stoppingToken);
                        continue;
                    }

                    TaskEnvelope? envelope = null;
                    try
                    {
                        envelope = JsonSerializer.Deserialize<TaskEnvelope>(json!);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "Failed to deserialize task from queue. Raw: {Raw}", json);
                        // Если сообщение некорректно, игнорируем его (или можно переместить в dead-letter).
                        continue;
                    }

                    if (envelope is null)
                    {
                        _logger.LogWarning("Deserialized envelope is null. Raw: {Raw}", json);
                        continue;
                    }

                    // Выполняем обработку через диспетчер.
                    var result = await _dispatcher.DispatchAsync(envelope, stoppingToken);

                    // Формируем сообщение для исходящей очереди — включаем статус и исходный конверт.
                    var outgoing = new
                    {
                        envelope.TaskId,
                        envelope.EnqueuedAt,
                        envelope.Type,
                        envelope.Source,
                        envelope.Priority,
                        processedAt = DateTimeOffset.UtcNow,
                        success = result.Success,
                        error = result.ErrorMessage,
                        result = result.OutgoingPayload
                    };

                    var outgoingJson = JsonSerializer.Serialize(outgoing);

                    // Помещаем результат в исходящую очередь (справа или слева по соглашению — используйте консистентно).
                    await db.ListLeftPushAsync(_outgoingKey, outgoingJson);

                    _logger.LogInformation("Task processed: taskId={TaskId}, success={Success}", envelope.TaskId, result.Success);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    // Завершаем аккуратно.
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Unhandled error in WorkerBackgroundService loop.");
                    // Небольшая пауза на случай неисправности Redis/сети.
                    await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
                }
            }

            _logger.LogInformation("WorkerBackgroundService stopping.");
        }
    }
}