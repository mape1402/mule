namespace Mule.Scheduling;

public enum MuleMisfirePolicy { Skip = 0, RunOnce = 1, CatchUp = 2 }

public enum MuleOverlapPolicy { Allow = 0, Skip = 1, Queue = 2 }

public enum MuleCronFormat { Standard = 0, IncludeSeconds = 1 }

public enum MuleScheduleStatus { Active = 0, Paused = 1, Disabled = 2, Completed = 3 }

public enum MuleTaskOccurrenceStatus
{
    Pending = 0,
    Claimed = 1,
    Materializing = 2,
    Enqueued = 3,
    Skipped = 4,
    Cancelled = 5,
    Faulted = 6,
    Running = 7,
    Completed = 8,
    Failed = 9
}

public enum MuleTaskOccurrenceSource { Schedule = 0, Enqueue = 1, Manual = 2, Misfire = 3 }
