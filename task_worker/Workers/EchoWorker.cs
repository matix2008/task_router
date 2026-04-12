using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace task_worker.Workers
{
    /// <summary>
    /// Простой тестовый worker, который 'эхо' возвращает payload как результат.
    /// Используется для проверки механизма dispatch'а.
    /// </summary>
    public sealed class EchoWorker : ITaskWorker
    {
        /// <summary>
        /// Обрабатывает задачи типа "echo".
        /// </summary>
        public bool CanHandle(string type) => string.Equals(type, "echo", StringComparison.OrdinalIgnoreCase);

        /// <summary>
        /// Возвращает успешный результат с эхо-полезной нагрузкой.
        /// </summary>
        public Task<WorkerResult> HandleAsync(TaskEnvelope envelope, CancellationToken cancellationToken = default)
        {
            // Формируем простой исходящий payload с полем echoed
            return Task.FromResult(new WorkerResult
            {
                Success = true,
                OutgoingPayload = new
                {
                    echoed = envelope.Payload
                }
            });
        }
    }
}