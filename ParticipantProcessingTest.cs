using Microsoft.Azure.Functions.Worker;
using Microsoft.Azure.Functions.Worker.Http;
using Microsoft.DurableTask;
using Microsoft.DurableTask.Client;
using Microsoft.Extensions.Logging;

namespace DurableFunctionPoc;

/// <summary>
/// Test class for validating the participant processing flow
/// 
/// Test Configuration:
/// - Total Records: 100
/// - Records per Sub-Orchestrator: 10 (creates 10 sub-orchestrators)
/// - Max Concurrent Sub-Orchestrators: 2 (runs 5 rounds)
/// - Parallel Degree (fan-out): 5 activities at a time
/// 
/// Expected Flow:
/// Round 1: SubOrch #1 + SubOrch #2 (10 records each, 5 parallel activities)
/// Round 2: SubOrch #3 + SubOrch #4
/// Round 3: SubOrch #5 + SubOrch #6
/// Round 4: SubOrch #7 + SubOrch #8
/// Round 5: SubOrch #9 + SubOrch #10
/// </summary>
public class ParticipantProcessingTest
{
    private readonly ILogger<ParticipantProcessingTest> _logger;
    private readonly IHttpClientFactory _httpClientFactory;

    // TEST Configuration constants
    private const int TEST_TOTAL_RECORDS = 100;
    private const int TEST_RECORDS_PER_SUB_ORCHESTRATOR = 10;  // 100 ÷ 10 = 10 sub-orchestrators
    private const int TEST_MAX_CONCURRENT_SUB_ORCHESTRATORS = 2; // 2 at a time = 5 rounds
    private const int TEST_PARALLEL_DEGREE = 5;                  // 5 activities fan-out

    // Static log file path - set once per test run
    private static string? _currentLogFilePath;
    private static readonly object _logLock = new();

    public ParticipantProcessingTest(
        ILogger<ParticipantProcessingTest> logger,
        IHttpClientFactory httpClientFactory)
    {
        _logger = logger;
        _httpClientFactory = httpClientFactory;
    }

    #region HTTP Trigger - Test Starter

    /// <summary>
    /// HTTP Trigger to start the TEST orchestration
    /// GET /api/RunParticipantProcessingTest
    /// </summary>
    [Function("RunParticipantProcessingTest")]
    public async Task<HttpResponseData> RunParticipantProcessingTest(
        [HttpTrigger(AuthorizationLevel.Anonymous, "get")] HttpRequestData req,
        [DurableClient] DurableTaskClient client)
    {
        // Initialize log file with timestamp
        _currentLogFilePath = Path.Combine(
            Environment.GetFolderPath(Environment.SpecialFolder.Desktop),
            $"DurableFunction_Test_{DateTime.Now:yyyyMMdd_HHmmss}.log");

        // Write initial log header
        WriteToLogFile("═══════════════════════════════════════════════════════════════════════════════");
        WriteToLogFile("                    DURABLE FUNCTION TEST STARTED");
        WriteToLogFile("═══════════════════════════════════════════════════════════════════════════════");
        WriteToLogFile($"Log File: {_currentLogFilePath}");
        WriteToLogFile("");
        WriteToLogFile("TEST CONFIGURATION:");
        WriteToLogFile($"  - Total Records: {TEST_TOTAL_RECORDS}");
        WriteToLogFile($"  - Records per Sub-Orchestrator: {TEST_RECORDS_PER_SUB_ORCHESTRATOR}");
        WriteToLogFile($"  - Max Concurrent Sub-Orchestrators: {TEST_MAX_CONCURRENT_SUB_ORCHESTRATORS}");
        WriteToLogFile($"  - Parallel Degree (fan-out): {TEST_PARALLEL_DEGREE}");
        WriteToLogFile($"  - Expected Sub-Orchestrators: {TEST_TOTAL_RECORDS / TEST_RECORDS_PER_SUB_ORCHESTRATOR}");
        WriteToLogFile($"  - Expected Rounds: {Math.Ceiling((double)TEST_TOTAL_RECORDS / TEST_RECORDS_PER_SUB_ORCHESTRATOR / TEST_MAX_CONCURRENT_SUB_ORCHESTRATORS)}");
        WriteToLogFile("");

        _logger.LogInformation("🧪 TEST: Starting test orchestration - Log file: {LogFile}", _currentLogFilePath);
        
        // Generate test records
        var records = Enumerable.Range(1, TEST_TOTAL_RECORDS)
            .Select(i => new ParticipantRecord
            {
                ParticipantId = $"TEST-P{i:D4}",
                Name = $"Test Participant {i}",
                Email = $"test.participant{i}@example.com"
            })
            .ToList();

        WriteToLogFile($"Generated {records.Count} test records");
        WriteToLogFile("");

        // Start the test orchestrator
        string instanceId = await client.ScheduleNewOrchestrationInstanceAsync(
            nameof(TestMainOrchestrator),
            records);

        WriteToLogFile($"Started MainOrchestrator with Instance ID: {instanceId}");
        WriteToLogFile("");

        var response = req.CreateResponse(System.Net.HttpStatusCode.OK);
        await response.WriteAsJsonAsync(new
        {
            message = "Test orchestration started",
            instanceId,
            logFile = _currentLogFilePath,
            configuration = new
            {
                totalRecords = TEST_TOTAL_RECORDS,
                recordsPerSubOrchestrator = TEST_RECORDS_PER_SUB_ORCHESTRATOR,
                maxConcurrentSubOrchestrators = TEST_MAX_CONCURRENT_SUB_ORCHESTRATORS,
                parallelDegree = TEST_PARALLEL_DEGREE
            },
            statusUrl = $"/api/GetTestStatus?instanceId={instanceId}"
        });

        return response;
    }

    /// <summary>
    /// Get test status and final log
    /// GET /api/GetTestStatus?instanceId=xxx
    /// </summary>
    [Function("GetTestStatus")]
    public async Task<HttpResponseData> GetTestStatus(
        [HttpTrigger(AuthorizationLevel.Anonymous, "get")] HttpRequestData req,
        [DurableClient] DurableTaskClient client)
    {
        var query = System.Web.HttpUtility.ParseQueryString(req.Url.Query);
        string? instanceId = query["instanceId"];

        if (string.IsNullOrEmpty(instanceId))
        {
            var badResponse = req.CreateResponse(System.Net.HttpStatusCode.BadRequest);
            await badResponse.WriteStringAsync("Please provide an 'instanceId' query parameter");
            return badResponse;
        }

        var metadata = await client.GetInstanceAsync(instanceId, getInputsAndOutputs: true);

        if (metadata == null)
        {
            var notFoundResponse = req.CreateResponse(System.Net.HttpStatusCode.NotFound);
            await notFoundResponse.WriteStringAsync($"No orchestration found with ID: {instanceId}");
            return notFoundResponse;
        }

        var response = req.CreateResponse(System.Net.HttpStatusCode.OK);
        await response.WriteAsJsonAsync(new
        {
            instanceId = metadata.InstanceId,
            name = metadata.Name,
            status = metadata.RuntimeStatus.ToString(),
            createdAt = metadata.CreatedAt,
            lastUpdatedAt = metadata.LastUpdatedAt,
            logFile = _currentLogFilePath,
            output = metadata.SerializedOutput
        });

        return response;
    }

    #endregion

    #region File Logging Helper (for activities only - not orchestrators)

    private static void WriteToLogFile(string message)
    {
        if (string.IsNullOrEmpty(_currentLogFilePath)) return;
        
        var logMessage = $"[{DateTime.Now:yyyy-MM-dd HH:mm:ss.fff}] {message}";
        lock (_logLock)
        {
            File.AppendAllText(_currentLogFilePath, logMessage + Environment.NewLine);
        }
    }

    #endregion

    #region Log Activity

    /// <summary>
    /// Activity to log messages to file - deterministic when called from orchestrator
    /// </summary>
    [Function(nameof(LogActivity))]
    public void LogActivity([ActivityTrigger] string message, FunctionContext context)
    {
        WriteToLogFile(message);
    }

    #endregion

    #region Test Main Orchestrator

    /// <summary>
    /// Test Main Orchestrator with specific test configuration
    /// </summary>
    [Function(nameof(TestMainOrchestrator))]
    public async Task<ProcessingSummary> TestMainOrchestrator(
        [OrchestrationTrigger] TaskOrchestrationContext context)
    {
        var logger = context.CreateReplaySafeLogger<ParticipantProcessingTest>();
        var records = context.GetInput<List<ParticipantRecord>>() ?? new List<ParticipantRecord>();

        // Log via activity to maintain determinism
        await context.CallActivityAsync(nameof(LogActivity), "───────────────────────────────────────────────────────────────────────────────");
        await context.CallActivityAsync(nameof(LogActivity), "MAIN ORCHESTRATOR STARTED");
        await context.CallActivityAsync(nameof(LogActivity), $"  Instance ID: {context.InstanceId}");
        await context.CallActivityAsync(nameof(LogActivity), $"  Total Records: {records.Count}");
        await context.CallActivityAsync(nameof(LogActivity), "───────────────────────────────────────────────────────────────────────────────");

        var startTime = context.CurrentUtcDateTime;
        var allResults = new List<ParticipantProcessingResult>();

        // Split records into batches
        var batches = records
            .Select((record, index) => new { record, index })
            .GroupBy(x => x.index / TEST_RECORDS_PER_SUB_ORCHESTRATOR)
            .Select((group, batchNum) => new SubOrchestratorInput
            {
                Records = group.Select(x => x.record).ToList(),
                BatchNumber = batchNum + 1,
                ParallelismDegree = TEST_PARALLEL_DEGREE
            })
            .ToList();

        await context.CallActivityAsync(nameof(LogActivity), $"Split into {batches.Count} batches of {TEST_RECORDS_PER_SUB_ORCHESTRATOR} records each");
        await context.CallActivityAsync(nameof(LogActivity), $"Will run {TEST_MAX_CONCURRENT_SUB_ORCHESTRATORS} sub-orchestrators at a time");
        await context.CallActivityAsync(nameof(LogActivity), "");

        int roundNumber = 0;
        
        // Process sub-orchestrators in batches
        for (int i = 0; i < batches.Count; i += TEST_MAX_CONCURRENT_SUB_ORCHESTRATORS)
        {
            roundNumber++;
            var currentBatches = batches.Skip(i).Take(TEST_MAX_CONCURRENT_SUB_ORCHESTRATORS).ToList();

            await context.CallActivityAsync(nameof(LogActivity), $"╔═══════════════════════════════════════════════════════════════════════════╗");
            await context.CallActivityAsync(nameof(LogActivity), $"║  ROUND {roundNumber}: Starting Sub-Orchestrators {i + 1} to {Math.Min(i + TEST_MAX_CONCURRENT_SUB_ORCHESTRATORS, batches.Count)}");
            await context.CallActivityAsync(nameof(LogActivity), $"╚═══════════════════════════════════════════════════════════════════════════╝");

            // Fan out to sub-orchestrators
            var subOrchestratorTasks = currentBatches
                .Select(batch => context.CallSubOrchestratorAsync<List<ParticipantProcessingResult>>(
                    nameof(TestSubOrchestrator),
                    batch))
                .ToList();

            // Wait for all sub-orchestrators in this batch
            var batchResults = await Task.WhenAll(subOrchestratorTasks);

            foreach (var results in batchResults)
            {
                allResults.AddRange(results);
            }

            await context.CallActivityAsync(nameof(LogActivity), $"Round {roundNumber} completed. Processed {currentBatches.Sum(b => b.Records.Count)} records.");
            await context.CallActivityAsync(nameof(LogActivity), "");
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
                .ToList()
        };

        await context.CallActivityAsync(nameof(LogActivity), "═══════════════════════════════════════════════════════════════════════════════");
        await context.CallActivityAsync(nameof(LogActivity), "                    MAIN ORCHESTRATOR COMPLETED");
        await context.CallActivityAsync(nameof(LogActivity), "═══════════════════════════════════════════════════════════════════════════════");
        await context.CallActivityAsync(nameof(LogActivity), $"  Total Records: {summary.TotalRecords}");
        await context.CallActivityAsync(nameof(LogActivity), $"  Success: {summary.SuccessCount}");
        await context.CallActivityAsync(nameof(LogActivity), $"  Failed: {summary.FailureCount}");
        await context.CallActivityAsync(nameof(LogActivity), $"  Duration: {summary.Duration}");
        if (summary.FailedParticipantIds.Any())
        {
            await context.CallActivityAsync(nameof(LogActivity), $"  Failed IDs: {string.Join(", ", summary.FailedParticipantIds)}");
        }
        await context.CallActivityAsync(nameof(LogActivity), "═══════════════════════════════════════════════════════════════════════════════");

        return summary;
    }

    #endregion

    #region Test Sub-Orchestrator

    /// <summary>
    /// Test Sub-Orchestrator with logging
    /// </summary>
    [Function(nameof(TestSubOrchestrator))]
    public async Task<List<ParticipantProcessingResult>> TestSubOrchestrator(
        [OrchestrationTrigger] TaskOrchestrationContext context)
    {
        var input = context.GetInput<SubOrchestratorInput>() ?? new SubOrchestratorInput();

        await context.CallActivityAsync(nameof(LogActivity), $"  ┌─────────────────────────────────────────────────────────────────────────┐");
        await context.CallActivityAsync(nameof(LogActivity), $"  │ SUB-ORCHESTRATOR #{input.BatchNumber} STARTED");
        await context.CallActivityAsync(nameof(LogActivity), $"  │   Records: {input.Records.Count}, Parallelism: {input.ParallelismDegree}");
        await context.CallActivityAsync(nameof(LogActivity), $"  │   Record IDs: {input.Records.First().ParticipantId} to {input.Records.Last().ParticipantId}");
        await context.CallActivityAsync(nameof(LogActivity), $"  └─────────────────────────────────────────────────────────────────────────┘");

        var allResults = new List<ParticipantProcessingResult>();
        int chunkNumber = 0;

        // Process records in chunks of ParallelismDegree
        for (int i = 0; i < input.Records.Count; i += input.ParallelismDegree)
        {
            chunkNumber++;
            var chunk = input.Records.Skip(i).Take(input.ParallelismDegree).ToList();

            await context.CallActivityAsync(nameof(LogActivity), $"    ├── Chunk {chunkNumber}: Fan-out {chunk.Count} parallel tasks (GET→PUT per record)");
            await context.CallActivityAsync(nameof(LogActivity), $"    │   IDs: {string.Join(", ", chunk.Select(r => r.ParticipantId))}");

            // Fan-out: Each record does GET → PUT sequentially, but records run in parallel
            var recordTasks = chunk.Select(async record =>
            {
                var result = new ParticipantProcessingResult
                {
                    ParticipantId = record.ParticipantId,
                    ProcessedAt = context.CurrentUtcDateTime
                };

                try
                {
                    // Step 1: GET Activity for this record
                    var participantDetails = await context.CallActivityAsync<ParticipantDetails?>(
                        nameof(TestGetParticipantDetailsActivity),
                        record.ParticipantId);

                    if (participantDetails == null)
                    {
                        result.Success = false;
                        result.ErrorMessage = "Failed to retrieve participant details";
                        return result;
                    }

                    // Step 2: PUT Activity for this record (immediately after GET)
                    var updateResult = await context.CallActivityAsync<ParticipantProcessingResult>(
                        nameof(TestMapAndUpdateParticipantActivity),
                        participantDetails);

                    return updateResult;
                }
                catch (Exception ex)
                {
                    result.Success = false;
                    result.ErrorMessage = ex.Message;
                    return result;
                }
            }).ToList();

            // Wait for all parallel GET→PUT chains to complete
            var chunkResults = await Task.WhenAll(recordTasks);
            allResults.AddRange(chunkResults);

            var successCount = chunkResults.Count(r => r.Success);
            var failCount = chunkResults.Count(r => !r.Success);
            await context.CallActivityAsync(nameof(LogActivity), $"    │   ✓ Chunk {chunkNumber} completed: {successCount} success, {failCount} failed");
        }

        await context.CallActivityAsync(nameof(LogActivity), $"  ┌─────────────────────────────────────────────────────────────────────────┐");
        await context.CallActivityAsync(nameof(LogActivity), $"  │ SUB-ORCHESTRATOR #{input.BatchNumber} COMPLETED");
        await context.CallActivityAsync(nameof(LogActivity), $"  │   Success: {allResults.Count(r => r.Success)}, Failed: {allResults.Count(r => !r.Success)}");
        await context.CallActivityAsync(nameof(LogActivity), $"  └─────────────────────────────────────────────────────────────────────────┘");
        await context.CallActivityAsync(nameof(LogActivity), "");

        return allResults;
    }

    #endregion

    #region Test Activities

    /// <summary>
    /// Test GET Activity with logging
    /// </summary>
    [Function(nameof(TestGetParticipantDetailsActivity))]
    public async Task<ParticipantDetails?> TestGetParticipantDetailsActivity(
        [ActivityTrigger] string participantId,
        FunctionContext context)
    {
        WriteToLogFile($"        → GET Activity: {participantId}");

        try
        {
            // Simulate API latency
            await Task.Delay(50);

            var details = new ParticipantDetails
            {
                ParticipantId = participantId,
                FullName = $"Full Name for {participantId}",
                Email = $"{participantId.ToLower()}@example.com",
                Phone = "+1-555-123-4567",
                Address = "123 Main St, City, State 12345",
                DateOfBirth = DateTime.UtcNow.AddYears(-30)
            };

            WriteToLogFile($"        ✓ GET Activity completed: {participantId}");
            return details;
        }
        catch (Exception ex)
        {
            WriteToLogFile($"        ✗ GET Activity FAILED: {participantId} - {ex.Message}");
            return null;
        }
    }

    /// <summary>
    /// Test PUT Activity with logging
    /// </summary>
    [Function(nameof(TestMapAndUpdateParticipantActivity))]
    public async Task<ParticipantProcessingResult> TestMapAndUpdateParticipantActivity(
        [ActivityTrigger] ParticipantDetails details,
        FunctionContext context)
    {
        WriteToLogFile($"        → PUT Activity: {details.ParticipantId}");

        var result = new ParticipantProcessingResult
        {
            ParticipantId = details.ParticipantId,
            ProcessedAt = DateTime.UtcNow
        };

        try
        {
            // Simulate API latency
            await Task.Delay(50);

            // Simulate 95% success rate for testing
            var success = Random.Shared.NextDouble() > 0.05;

            result.Success = success;
            if (success)
            {
                WriteToLogFile($"        ✓ PUT Activity completed: {details.ParticipantId}");
            }
            else
            {
                result.ErrorMessage = "Simulated failure for testing";
                WriteToLogFile($"        ✗ PUT Activity FAILED (simulated): {details.ParticipantId}");
            }

            return result;
        }
        catch (Exception ex)
        {
            result.Success = false;
            result.ErrorMessage = ex.Message;
            WriteToLogFile($"        ✗ PUT Activity FAILED: {details.ParticipantId} - {ex.Message}");
            return result;
        }
    }

    #endregion
}
