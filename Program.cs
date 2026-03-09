using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.IdentityModel.Tokens;
using Microsoft.OpenApi;
using StackExchange.Redis;
using System.Collections.Generic;
using System.Security.Claims;
using System.Text.Json;
using task_router.Contracts;


var builder = WebApplication.CreateBuilder(args);

// Swagger для тестов
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen(options =>
{
    options.AddSecurityDefinition("bearer", new OpenApiSecurityScheme
    {
        Type = SecuritySchemeType.Http,
        Scheme = "bearer",
        BearerFormat = "JWT",
        Description = "JWT Authorization header using the Bearer scheme."
    });

    // В v10+ AddSecurityRequirement принимает Func<OpenApiDocument,...>
    options.AddSecurityRequirement(document => new OpenApiSecurityRequirement
    {
        [new OpenApiSecuritySchemeReference("bearer", document)] = new List<string>()
    });
});

builder.Services.AddAuthentication(JwtBearerDefaults.AuthenticationScheme)
    .AddJwtBearer(options =>
    {
        options.Authority = builder.Configuration["Auth:Keycloak:Authority"];
        options.RequireHttpsMetadata = false; // локально без HTTPS

        options.TokenValidationParameters = new TokenValidationParameters
        {
            ValidateAudience = false,          // для тренировки проще; позже ужесточим
            RoleClaimType = ClaimTypes.Role
        };
    });

builder.Services.AddAuthorization(options =>
{
    options.AddPolicy("submit", p => p.RequireRole("submit"));
});

builder.Services.AddSingleton<IConnectionMultiplexer>(sp =>
{
    var cfg = sp.GetRequiredService<IConfiguration>();
    var cs = cfg["Redis:ConnectionString"] ?? "localhost:6379";
    return ConnectionMultiplexer.Connect(cs);
});

var app = builder.Build();

app.UseSwagger();
app.UseSwaggerUI();
app.UseAuthentication();
app.UseAuthorization();

#if DEBUG
// health-check (быстро проверить, что сервис жив)
app.MapGet("/", () => Results.Ok(new { status = "ok" }));

app.MapGet("/whoami", (ClaimsPrincipal user) =>
    Results.Ok(user.Claims.Select(c => new { c.Type, c.Value })))
.RequireAuthorization();
#endif

// health-check (быстро проверить, что сервис жив)
app.MapGet("/health", () => Results.Ok(new { status = "ok" }));

// основной endpoint
app.MapPost("/submitTask", (SubmitTaskRequest request, ILogger<Program> logger, IConnectionMultiplexer redis, IConfiguration config) =>
{
    // Валидация
    var errors = new Dictionary<string, string[]>();

    if (string.IsNullOrWhiteSpace(request.Type))
        errors["type"] = ["Field 'type' is required."];

    if (request.Payload is null)
        errors["payload"] = ["Field 'payload' is required."];

    if (request.Priority is not null && (request.Priority < 0 || request.Priority > 5))
        errors["priority"] = ["Field 'priority' must be in range 0..5."];

    if (errors.Count > 0)
        return Results.ValidationProblem(errors);


    var taskId = Guid.NewGuid();
    var enqueuedAt = DateTimeOffset.UtcNow;
    var queueKey = config["Redis:QueueKey"] ?? "tasks:incoming";

    var envelope = new
    {
        taskId,
        enqueuedAt,
        type = request.Type,
        payload = request.Payload,
        priority = request.Priority,
        source = request.Source
    };

    var json = JsonSerializer.Serialize(envelope);

    // Лог
    logger.LogInformation("Task accepted: taskId={TaskId}, type={Type}, source={Source}, priority={Priority}",
        taskId, request.Type, request.Source, request.Priority);

    // Кладем в очередь
    redis.GetDatabase().ListLeftPush(queueKey, json);

    // Лог
    logger.LogInformation("Task enqueued: taskId={TaskId}, queue={QueueKey}", taskId, queueKey);

    return Results.Accepted(value: new SubmitTaskResponse
    {
        TaskId = taskId,
        EnqueuedAt = enqueuedAt
    });
}).RequireAuthorization("submit");

app.Run();
