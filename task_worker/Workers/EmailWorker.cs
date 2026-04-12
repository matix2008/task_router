using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace task_worker.Workers
{
    /// <summary>
    /// Worker для обработки задач типа "send-email". В примере имитирует доставку письма.
    /// </summary>
    public sealed class EmailWorker : ITaskWorker
    {
        /// <summary>
        /// Обрабатывает задачи типа "send-email".
        /// </summary>
        public bool CanHandle(string type) => string.Equals(type, "send-email", StringComparison.OrdinalIgnoreCase);

        /// <summary>
        /// Обрабатывает отправку письма: проверяет наличие поля "to" в payload и эмулирует задержку отправки.
        /// Возвращает результат с информацией о доставке.
        /// </summary>
        public async Task<WorkerResult> HandleAsync(TaskEnvelope envelope, CancellationToken cancellationToken = default)
        {
            try
            {
                // Ожидаем, что payload содержит { to: string, subject: string, body: string }
                var doc = envelope.Payload;

                if (!doc.TryGetProperty("to", out var toProp))
                    return new WorkerResult { Success = false, ErrorMessage = "Missing 'to' in payload" };

                var to = toProp.GetString();

                // Эмулируем отправку письма
                await Task.Delay(200, cancellationToken);

                return new WorkerResult
                {
                    Success = true,
                    OutgoingPayload = new { deliveredTo = to }
                };
            }
            catch (Exception ex)
            {
                return new WorkerResult { Success = false, ErrorMessage = ex.Message };
            }
        }
    }
}