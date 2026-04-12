using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace task_worker.Workers
{
    /// <summary>
    /// ѕример worker-а дл€ задач типа "send-email". «десь показан каркас Ч в реальном приложении
    /// нужно интегрировать SMTP/сервис отправки сообщений и обработку ошибок.
    /// </summary>
    public sealed class EmailWorker : ITaskWorker
    {
        public bool CanHandle(string type) => string.Equals(type, "send-email", StringComparison.OrdinalIgnoreCase);

        public async Task<WorkerResult> HandleAsync(TaskEnvelope envelope, CancellationToken cancellationToken = default)
        {
            try
            {
                // ќжидаем, что payload содержит { to: string, subject: string, body: string }.
                var doc = envelope.Payload;

                if (!doc.TryGetProperty("to", out var toProp))
                    return new WorkerResult { Success = false, ErrorMessage = "Missing 'to' in payload" };

                var to = toProp.GetString();

                // «десь должна быть логика отправки письма. ƒл€ примера Ч симулируем задержку.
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