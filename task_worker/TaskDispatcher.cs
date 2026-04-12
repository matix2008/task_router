using Microsoft.Extensions.Logging;
using StackExchange.Redis;
using System.Text.Json;
using System.Linq;
using System.Threading.Tasks;
using System.Threading;
using System.Collections.Generic;

namespace task_worker
{
    /// <summary>
    /// Диспетчер задач: находит подходящий worker и вызывает его.
    /// Если worker не найден — возвращает неудачный результат.
    /// </summary>
    public sealed class TaskDispatcher
    {
        private readonly IEnumerable<ITaskWorker> _workers;
        private readonly ILogger<TaskDispatcher> _logger;

        /// <summary>
        /// Берёт зарегистрированные worker'ы из DI и logger.
        /// </summary>
        public TaskDispatcher(IEnumerable<ITaskWorker> workers, ILogger<TaskDispatcher> logger)
        {
            _workers = workers;
            _logger = logger;
        }

        /// <summary>
        /// Находит worker по типу задачи и вызывает его обработчик.
        /// В случае исключения возвращает неуспешный WorkerResult с текстом ошибки.
        /// </summary>
        /// <param name="envelope">Оболочка задачи для обработки.</param>
        /// <param name="cancellationToken">Токен отмены для прерывания обработки.</param>
        /// <returns>Результат работы worker-а.</returns>
        public async Task<WorkerResult> DispatchAsync(TaskEnvelope envelope, CancellationToken cancellationToken)
        {
            var type = envelope.Type ?? string.Empty;
            var worker = _workers.FirstOrDefault(w => w.CanHandle(type));

            if (worker is null)
            {
                _logger.LogWarning("No worker found for task type '{Type}', taskId={TaskId}", type, envelope.TaskId);
                return new WorkerResult { Success = false, ErrorMessage = $"No worker for type '{type}'" };
            }

            try
            {
                _logger.LogInformation("Dispatching taskId={TaskId} to worker {WorkerType}", envelope.TaskId, worker.GetType().Name);
                var result = await worker.HandleAsync(envelope, cancellationToken);
                return result;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                _logger.LogInformation("Processing cancelled for taskId={TaskId}", envelope.TaskId);
                return new WorkerResult { Success = false, ErrorMessage = "Cancelled" };
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Worker {Worker} failed for taskId={TaskId}", worker.GetType().Name, envelope.TaskId);
                return new WorkerResult { Success = false, ErrorMessage = ex.Message };
            }
        }
    }
}