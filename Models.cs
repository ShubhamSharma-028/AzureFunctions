namespace DurableFunctionPoc;

/// <summary>
/// Represents a participant record to be processed
/// </summary>
public class ParticipantRecord
{
    public string ParticipantId { get; set; } = string.Empty;
    public string Name { get; set; } = string.Empty;
    public string Email { get; set; } = string.Empty;
    // Add more properties as needed
}

/// <summary>
/// Response from the GET participant details API
/// </summary>
public class ParticipantDetails
{
    public string ParticipantId { get; set; } = string.Empty;
    public string FullName { get; set; } = string.Empty;
    public string Email { get; set; } = string.Empty;
    public string Phone { get; set; } = string.Empty;
    public string Address { get; set; } = string.Empty;
    public DateTime? DateOfBirth { get; set; }
    public Dictionary<string, object>? AdditionalData { get; set; }
}

/// <summary>
/// DTO for the PUT API call
/// </summary>
public class ParticipantUpdateDto
{
    public string ParticipantId { get; set; } = string.Empty;
    public string ProcessedName { get; set; } = string.Empty;
    public string NormalizedEmail { get; set; } = string.Empty;
    public string FormattedPhone { get; set; } = string.Empty;
    public string FormattedAddress { get; set; } = string.Empty;
    public DateTime ProcessedAt { get; set; }
    public string Status { get; set; } = string.Empty;
}

/// <summary>
/// Result of processing a single participant
/// </summary>
public class ParticipantProcessingResult
{
    public string ParticipantId { get; set; } = string.Empty;
    public bool Success { get; set; }
    public string? ErrorMessage { get; set; }
    public DateTime ProcessedAt { get; set; }
}

/// <summary>
/// Input for the sub-orchestrator
/// </summary>
public class SubOrchestratorInput
{
    public List<ParticipantRecord> Records { get; set; } = new();
    public int BatchNumber { get; set; }
    public int ParallelismDegree { get; set; } = 5;
}

/// <summary>
/// Summary result from processing
/// </summary>
public class ProcessingSummary
{
    public int TotalRecords { get; set; }
    public int SuccessCount { get; set; }
    public int FailureCount { get; set; }
    public TimeSpan Duration { get; set; }
    public List<string> FailedParticipantIds { get; set; } = new();
}
