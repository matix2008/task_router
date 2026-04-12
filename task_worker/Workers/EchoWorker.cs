using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace task_worker.Workers
{
    /// <summary>
    /// ѕростой пример worker-а, который обрабатывает задачи типа "echo" Ч возвращает payload как есть.
    /// ѕоказывает минимальную реализацию ITaskWorker.
    /// </summary>
    public sealed class EchoWorker : ITaskWorker
    {
        public bool CanHandle(string type) => string.Equals(type, "echo", StringComparison.OrdinalIgnoreCase);

        public Task<WorkerResult> HandleAsync(TaskEnvelope envelope, CancellationToken cancellationToken = default)
        {
            // ѕросто "обрабатываем" и возвращаем тот же payload.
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