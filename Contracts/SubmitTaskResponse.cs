namespace task_router.Contracts
{
    public class SubmitTaskResponse
    {
        public Guid TaskId { get; set; }
        public DateTimeOffset EnqueuedAt { get; set; }
    }
}
