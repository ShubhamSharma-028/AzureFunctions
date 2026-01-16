using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Azure.Functions.Worker.Http;
using Microsoft.DurableTask;
using Microsoft.DurableTask.Client;
using Microsoft.Extensions.Logging;
using System.Net.Http.Json;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace DurableFunctionPoc;

/// <summary>
/// Durable Function for processing 80K participant records
/// Architecture:
/// - Main Orchestrator: Splits 80K records into 1K batches → calls 80 sub-orchestrators
/// - Sub-Orchestrator: Processes 1K records with fan-out of 5 parallel activities
/// - Activities: GET participant details → DTO mapping → PUT update
/// </summary>
public class ParticipantProcessing
{
    private readonly ILogger<ParticipantProcessing> _logger;
    private readonly IHttpClientFactory _httpClientFactory;

    // Configuration constants
    private const int RECORDS_PER_SUB_ORCHESTRATOR = 1000;  // Split 80K into batches of 1K
    private const int PARALLEL_DEGREE = 5;                  // Fan-out 5 activities at a time in SubOrchestrator
    private const int MAX_CONCURRENT_SUB_ORCHESTRATORS = 5; // Run 5 sub-orchestrators concurrently in MainOrchestrator

    public ParticipantProcessing(
        ILogger<ParticipantProcessing> logger,
        IHttpClientFactory httpClientFactory)
    {
        _logger = logger;
        _httpClientFactory = httpClientFactory;
    }

    #region HTTP Trigger - Starter Function

    /// <summary>
    /// HTTP Trigger to start the participant processing orchestration
    /// POST /api/StartParticipantProcessing
    /// Body: Array of ParticipantRecord objects (or empty to use mock data)
    /// </summary>
    [Function("StartParticipantProcessing")]
    public async Task<HttpResponseData> StartParticipantProcessing(
        [HttpTrigger(AuthorizationLevel.Anonymous, "post")] HttpRequestData req,
        [DurableClient] DurableTaskClient client)
    {
        _logger.LogInformation("🚀 Received request to start participant processing");

        List<ParticipantRecord> records;

        try
        {
            // Read records from request body
            var requestBody = await req.ReadAsStringAsync();
            
            if (string.IsNullOrWhiteSpace(requestBody))
            {
                var badResponse = req.CreateResponse(System.Net.HttpStatusCode.BadRequest);
                await badResponse.WriteStringAsync("Request body must contain an array of ParticipantRecord objects");
                return badResponse;
            }

            records = JsonSerializer.Deserialize<List<ParticipantRecord>>(requestBody, 
                new JsonSerializerOptions { PropertyNameCaseInsensitive = true }) ?? new List<ParticipantRecord>();

            if (records.Count == 0)
            {
                var badResponse = req.CreateResponse(System.Net.HttpStatusCode.BadRequest);
                await badResponse.WriteStringAsync("Request body must contain at least one ParticipantRecord");
                return badResponse;
            }
        }
        catch (JsonException ex)
        {
            var badResponse = req.CreateResponse(System.Net.HttpStatusCode.BadRequest);
            await badResponse.WriteStringAsync($"Invalid JSON format: {ex.Message}");
            return badResponse;
        }

        _logger.LogInformation("📊 Starting orchestration with {Count} records", records.Count);

        // Start the main orchestrator
        string instanceId = await client.ScheduleNewOrchestrationInstanceAsync(
            nameof(MainOrchestrator),
            records);

        _logger.LogInformation("📋 Started main orchestration with ID: {InstanceId}", instanceId);

        return await client.CreateCheckStatusResponseAsync(req, instanceId);
    }



    #endregion

    #region Main Orchestrator - Handles 80K records

    /// <summary>
    /// Main Orchestrator: Splits 80K records into batches of 1K and calls sub-orchestrators
    /// </summary>
    [Function(nameof(MainOrchestrator))]
    public async Task<ProcessingSummary> MainOrchestrator(
        [OrchestrationTrigger] TaskOrchestrationContext context)
    {
        var logger = context.CreateReplaySafeLogger<ParticipantProcessing>();
        var records = context.GetInput<List<ParticipantRecord>>() ?? new List<ParticipantRecord>();
        
        logger.LogInformation("🎭 Main Orchestrator started with {Count} records", records.Count);

        var startTime = context.CurrentUtcDateTime;
        var allResults = new List<ParticipantProcessingResult>();

        // Split records into batches of 1000
        var batches = records
            .Select((record, index) => new { record, index })
            .GroupBy(x => x.index / RECORDS_PER_SUB_ORCHESTRATOR)
            .Select((group, batchNum) => new SubOrchestratorInput
            {
                Records = group.Select(x => x.record).ToList(),
                BatchNumber = batchNum + 1,
                ParallelismDegree = PARALLEL_DEGREE
            })
            .ToList();

        logger.LogInformation("📦 Split into {BatchCount} batches of ~{BatchSize} records each", 
            batches.Count, RECORDS_PER_SUB_ORCHESTRATOR);

        // Process sub-orchestrators in batches to limit concurrency
        for (int i = 0; i < batches.Count; i += MAX_CONCURRENT_SUB_ORCHESTRATORS)
        {
            var currentBatches = batches.Skip(i).Take(MAX_CONCURRENT_SUB_ORCHESTRATORS).ToList();
            
            logger.LogInformation("🔄 Processing sub-orchestrator batch {Start}-{End} of {Total}", 
                i + 1, Math.Min(i + MAX_CONCURRENT_SUB_ORCHESTRATORS, batches.Count), batches.Count);

            // Fan out to sub-orchestrators
            var subOrchestratorTasks = currentBatches
                .Select(batch => context.CallSubOrchestratorAsync<List<ParticipantProcessingResult>>(
                    nameof(SubOrchestrator), 
                    batch))
                .ToList();

            // Wait for all sub-orchestrators in this batch to complete
            var batchResults = await Task.WhenAll(subOrchestratorTasks);
            
            foreach (var results in batchResults)
            {
                allResults.AddRange(results);
            }
        }

        var endTime = context.CurrentUtcDateTime;

        // Compile summary
        var summary = new ProcessingSummary
        {
            TotalRecords = records.Count,
            SuccessCount = allResults.Count(r => r.Success),
            FailureCount = allResults.Count(r => !r.Success),
            Duration = endTime - startTime,
            FailedParticipantIds = allResults
                .Where(r => !r.Success)
                .Select(r => r.ParticipantId)
                .Take(100) // Limit to first 100 failures
                .ToList()
        };

        logger.LogInformation(
            "✅ Main Orchestrator completed. Total: {Total}, Success: {Success}, Failed: {Failed}, Duration: {Duration}", 
            summary.TotalRecords, summary.SuccessCount, summary.FailureCount, summary.Duration);

        return summary;
    }

    #endregion

    #region Sub-Orchestrator - Handles 1K records with fan-out of 5

    /// <summary>
    /// Sub-Orchestrator: Processes 1K records with fan-out parallelism of 5
    /// Pattern: Fan-out → GET Activity → PUT Activity → Wait for all
    /// </summary>
    [Function(nameof(SubOrchestrator))]
    public async Task<List<ParticipantProcessingResult>> SubOrchestrator(
        [OrchestrationTrigger] TaskOrchestrationContext context)
    {
        var logger = context.CreateReplaySafeLogger<ParticipantProcessing>();
        var input = context.GetInput<SubOrchestratorInput>() ?? new SubOrchestratorInput();
        
        logger.LogInformation("🎭 Sub-Orchestrator Batch #{BatchNumber} started with {Count} records, parallelism: {Parallelism}", 
            input.BatchNumber, input.Records.Count, input.ParallelismDegree);

        var allResults = new List<ParticipantProcessingResult>();

        // Process records in chunks of ParallelismDegree (5 at a time)
        for (int i = 0; i < input.Records.Count; i += input.ParallelismDegree)
        {
            var chunk = input.Records.Skip(i).Take(input.ParallelismDegree).ToList();
            
            // Fan-out: 5 parallel branches, each doing GET → PUT sequentially
            var tasks = chunk.Select(async record =>
            {
                var result = new ParticipantProcessingResult
                {
                    ParticipantId = record.ParticipantId,
                    ProcessedAt = context.CurrentUtcDateTime
                };

                try
                {
                    // Step 1: GET Activity
                    var participantDetails = await context.CallActivityAsync<ParticipantDetails?>(
                        nameof(GetParticipantDetailsActivity),
                        record.ParticipantId);

                    if (participantDetails == null)
                    {
                        result.Success = false;
                        result.ErrorMessage = "Failed to retrieve participant details";
                        return result;
                    }

                    // Step 2: PUT Activity (chained after GET)
                    var updateSuccess = await context.CallActivityAsync<bool>(
                        nameof(MapAndUpdateParticipantActivity),
                        participantDetails);

                    result.Success = updateSuccess;
                    if (!updateSuccess)
                    {
                        result.ErrorMessage = "Failed to update participant";
                    }
                }
                catch (Exception ex)
                {
                    result.Success = false;
                    result.ErrorMessage = ex.Message;
                }

                return result;
            }).ToList();

            // Wait for all 5 parallel branches to complete
            var chunkResults = await Task.WhenAll(tasks);
            allResults.AddRange(chunkResults);

            // Log progress every 100 records
            if ((i + input.ParallelismDegree) % 100 == 0 || i + input.ParallelismDegree >= input.Records.Count)
            {
                logger.LogInformation("📊 Batch #{BatchNumber}: Processed {Processed}/{Total} records", 
                    input.BatchNumber, Math.Min(i + input.ParallelismDegree, input.Records.Count), input.Records.Count);
            }
        }

        logger.LogInformation("✅ Sub-Orchestrator Batch #{BatchNumber} completed. Success: {Success}, Failed: {Failed}", 
            input.BatchNumber, 
            allResults.Count(r => r.Success), 
            allResults.Count(r => !r.Success));

        return allResults;
    }

    #endregion

    #region Activities

    /// <summary>
    /// Activity 1: GET participant details from API
    /// </summary>
    [Function(nameof(GetParticipantDetailsActivity))]
    public async Task<ParticipantDetails?> GetParticipantDetailsActivity(
        [ActivityTrigger] string participantId,
        FunctionContext context)
    {
        try
        {
            _logger.LogDebug("📥 GET Activity: Fetching details for participant: {ParticipantId}", participantId);

            var client = _httpClientFactory.CreateClient("ParticipantApi");
            
            var response = await client.GetAsync($"/api/participants/{participantId}");
            response.EnsureSuccessStatusCode();
            
            var details = await response.Content.ReadFromJsonAsync<ParticipantDetails>();

            _logger.LogDebug("✅ GET Activity: Successfully retrieved details for: {ParticipantId}", participantId);
            return details;
        }
        catch (HttpRequestException ex)
        {
            _logger.LogError(ex, "❌ GET Activity: HTTP error fetching participant: {ParticipantId}", participantId);
            return null;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "❌ GET Activity: Error fetching participant: {ParticipantId}", participantId);
            return null;
        }
    }

    /// <summary>
    /// Activity 2: DTO Mapping + PUT update to API
    /// </summary>
    [Function(nameof(MapAndUpdateParticipantActivity))]
    public async Task<bool> MapAndUpdateParticipantActivity(
        [ActivityTrigger] ParticipantDetails details,
        FunctionContext context)
    {
        try
        {
            _logger.LogDebug("📤 PUT Activity: Mapping and updating participant: {ParticipantId}", details.ParticipantId);

            // Step 1: DTO Mapping
            var updateDto = new ParticipantUpdateDto
            {
                ParticipantId = details.ParticipantId,
                ProcessedName = details.FullName?.ToUpperInvariant() ?? string.Empty,
                NormalizedEmail = details.Email?.ToLowerInvariant().Trim() ?? string.Empty,
                FormattedPhone = FormatPhoneNumber(details.Phone),
                FormattedAddress = FormatAddress(details.Address),
                ProcessedAt = DateTime.UtcNow,
                Status = "Processed"
            };

            // Step 2: PUT update
            var client = _httpClientFactory.CreateClient("ParticipantApi");
            
            var response = await client.PutAsJsonAsync($"/api/participants/{updateDto.ParticipantId}", updateDto);
            
            if (response.IsSuccessStatusCode)
            {
                _logger.LogDebug("✅ PUT Activity: Successfully updated participant: {ParticipantId}", details.ParticipantId);
                return true;
            }
            else
            {
                _logger.LogWarning("⚠️ PUT Activity: Failed to update participant: {ParticipantId}, Status: {StatusCode}", 
                    details.ParticipantId, response.StatusCode);
                return false;
            }
        }
        catch (HttpRequestException ex)
        {
            _logger.LogError(ex, "❌ PUT Activity: HTTP error updating participant: {ParticipantId}", details.ParticipantId);
            return false;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "❌ PUT Activity: Error updating participant: {ParticipantId}", details.ParticipantId);
            return false;
        }
    }

    private static string FormatPhoneNumber(string? phone)
    {
        if (string.IsNullOrWhiteSpace(phone)) return string.Empty;
        
        // Remove non-numeric characters
        var digits = new string(phone.Where(char.IsDigit).ToArray());
        
        // Format as (XXX) XXX-XXXX if 10 digits
        if (digits.Length == 10)
            return $"({digits[..3]}) {digits[3..6]}-{digits[6..]}";
        
        return phone;
    }

    private static string FormatAddress(string? address)
    {
        if (string.IsNullOrWhiteSpace(address)) return string.Empty;
        
        // Normalize whitespace and capitalize
        return string.Join(" ", address.Split(' ', StringSplitOptions.RemoveEmptyEntries))
            .Trim();
    }

    #endregion

    #region Status Endpoints

    /// <summary>
    /// Get detailed status of a processing orchestration
    /// GET /api/GetParticipantProcessingStatus?instanceId=xxx
    /// </summary>
    [Function("GetParticipantProcessingStatus")]
    public async Task<IActionResult> GetParticipantProcessingStatus(
        [HttpTrigger(AuthorizationLevel.Anonymous, "get")] HttpRequest req,
        [DurableClient] DurableTaskClient client)
    {
        string? instanceId = req.Query["instanceId"];

        if (string.IsNullOrEmpty(instanceId))
        {
            return new BadRequestObjectResult("Please provide an 'instanceId' query parameter");
        }

        var metadata = await client.GetInstanceAsync(instanceId, getInputsAndOutputs: true);

        if (metadata == null)
        {
            return new NotFoundObjectResult($"No orchestration found with ID: {instanceId}");
        }

        return new OkObjectResult(new
        {
            instanceId = metadata.InstanceId,
            name = metadata.Name,
            status = metadata.RuntimeStatus.ToString(),
            createdAt = metadata.CreatedAt,
            lastUpdatedAt = metadata.LastUpdatedAt,
            output = metadata.RuntimeStatus == OrchestrationRuntimeStatus.Completed 
                ? JsonSerializer.Deserialize<ProcessingSummary>(metadata.SerializedOutput ?? "{}")
                : null
        });
    }

    /// <summary>
    /// Purge completed orchestrations older than specified hours
    /// DELETE /api/PurgeCompletedOrchestrations?hoursOld=24
    /// </summary>
    [Function("PurgeCompletedOrchestrations")]
    public async Task<IActionResult> PurgeCompletedOrchestrations(
        [HttpTrigger(AuthorizationLevel.Anonymous, "delete")] HttpRequest req,
        [DurableClient] DurableTaskClient client)
    {
        int hoursOld = int.TryParse(req.Query["hoursOld"], out int h) ? h : 24;
        
        var cutoff = DateTimeOffset.UtcNow.AddHours(-hoursOld);
        
        var result = await client.PurgeAllInstancesAsync(
            new PurgeInstancesFilter
            {
                CreatedFrom = DateTimeOffset.MinValue,
                CreatedTo = cutoff,
                Statuses = new[] 
                { 
                    OrchestrationRuntimeStatus.Completed,
                    OrchestrationRuntimeStatus.Failed,
                    OrchestrationRuntimeStatus.Terminated
                }
            });

        return new OkObjectResult(new
        {
            message = $"Purged orchestrations older than {hoursOld} hours",
            purgedCount = result.PurgedInstanceCount
        });
    }

    #endregion
}
