namespace Mule.ControlPlane;

public enum ControlPlaneEventKind
{
    ActionCreated = 0,
    ExecutionStarted = 1,
    AttemptStarted = 2,
    AttemptFailed = 3,
    RetryScheduled = 4,
    ActionCompleted = 5,
    RetriesExhausted = 6,
    ActionCancelled = 7,
    ReplayRequested = 8,
    ReplayAccepted = 9,
    ReplayRejected = 10,
    ReplayCompleted = 11,
    ReplayFailed = 12,
    ActionProgress = 13,
    ActionResult = 14,
    ExecutionPlanChanged = 15,
    ExecutionPlanStepChanged = 16,
    Extension = 100
}
