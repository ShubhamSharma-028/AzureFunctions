using Microsoft.Azure.Functions.Worker;
using Microsoft.Azure.Functions.Worker.Builder;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

var builder = FunctionsApplication.CreateBuilder(args);

builder.ConfigureFunctionsWebApplication();

builder.Services
    .AddApplicationInsightsTelemetryWorkerService()
    .ConfigureFunctionsApplicationInsights();

// Register HttpClientFactory for API calls
builder.Services.AddHttpClient("ParticipantApi", client =>
{
    // TODO: Configure your actual API base URL
    client.BaseAddress = new Uri("https://your-api-endpoint.com");
    client.Timeout = TimeSpan.FromSeconds(30);
});

builder.Build().Run();
