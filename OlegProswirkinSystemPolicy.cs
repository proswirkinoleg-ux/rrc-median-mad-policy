using System;
using System.Collections.Generic;
using System.Linq;
using SPS.Abstractions;

namespace SPS.Student;

public sealed class OlegProswirkinSystemPolicy : ISystemPolicy
{
    public IRequestPolicy RpcPolicy { get; } = new MedianMadPolicy();

    private readonly Dictionary<string, KeyStats> keys = new();
    private readonly Dictionary<long, TimeSpan> lastHeartbeat = new();
    private readonly Dictionary<long, double> speeds = new();
    private readonly Dictionary<long, TimeSpan> suspectUntil = new();
    private TimeSpan heartbeatInterval = TimeSpan.FromMilliseconds(500);
    private TimeSpan lastRequest, lastWorkerDemand, lastApiPressure;
    private double workerPrice, workerSpeed = 1;
    private int workerSlots = 1;

    public void Observe(SystemObservation observation)
    {
        if (observation.Settings != null)
        {
            var settings = observation.Settings;
            heartbeatInterval = settings.HeartbeatInterval;
            workerPrice = (double)settings.Worker.PricePerSecond;
            workerSpeed = settings.Worker.Speed;
            workerSlots = settings.Worker.Slots;
        }

        if (observation.Kind == ObservationKind.RequestArrived)
            lastRequest = observation.Now;

        if (observation.EndpointId is not long id) return;
        if (observation.Kind == ObservationKind.WorkerHeartbeatReceived)
            lastHeartbeat[id] = observation.Now;
        if (observation.Kind == ObservationKind.InstanceStopped)
        {
            lastHeartbeat.Remove(id);
            speeds.Remove(id);
            suspectUntil.Remove(id);
        }
    }

    // После верхней границы терпения клиента работа уже не приносит выручку.
    public TimeSpan? GetProcessingBudget(RequestInfo request, Random random)
    {
        if (request.Kind == RequestKind.Metadata) return TimeSpan.FromSeconds(1.5);
        if (request.Kind == RequestKind.Preview) return TimeSpan.FromSeconds(3);
        return TimeSpan.FromSeconds(60);
    }

    private sealed class KeyStats
    {
        public TimeSpan LastRead;
        public TimeSpan MaxAge;
        public double Demand;
    }

    public CacheReadDecision OnCacheRead(CacheReadContext context, Random random)
    {
        var request = context.Request;
        if (!keys.TryGetValue(request.ResourceKey, out var stats))
        {
            stats = new KeyStats();
            keys.Add(request.ResourceKey, stats);
        }

        // Недавние обращения важнее старых, поскольку популярные ключи меняются.
        double idle = (context.Now - stats.LastRead).TotalSeconds;
        stats.Demand = stats.Demand * Math.Exp(-idle / 10) + (double)request.Revenue;
        stats.LastRead = context.Now;
        if (request.MaxDataAge > stats.MaxAge) stats.MaxAge = request.MaxDataAge;

        // Доставка записи из кэша занимает ещё 2 мс.
        if (context.Entry != null &&
            context.Now - context.Entry.SourceObservedAt + TimeSpan.FromMilliseconds(2) <= request.MaxDataAge)
            return CacheReadDecision.ServeCached();

        // При нескольких загрузках выбираем самую новую.
        FetchInfo? newest = null;
        foreach (var fetch in context.PendingFetches)
        {
            if (context.Now - fetch.StartedAt >= request.MaxDataAge) continue;
            if (newest == null || fetch.StartedAt > newest.StartedAt) newest = fetch;
        }
        if (newest != null) return CacheReadDecision.JoinFetch(newest.Id);
        return CacheReadDecision.StartFetch();
    }

    private double CachePriority(CacheEntryInfo entry, TimeSpan now)
    {
        if (!keys.TryGetValue(entry.Key, out var stats)) return 0;
        if (now - entry.SourceObservedAt >= stats.MaxAge) return 0;
        double idle = (now - stats.LastRead).TotalSeconds;
        return stats.Demand * Math.Exp(-idle / 10) / entry.SizeBytes;
    }

    public CacheWriteDecision OnCacheFill(CacheFillContext context, Random random)
    {
        var value = context.Value;
        if (value.SizeBytes > context.CapacityBytes || !keys.TryGetValue(value.Key, out var stats))
            return CacheWriteDecision.Skip();

        TimeSpan ttl = stats.MaxAge - (context.Now - value.SourceObservedAt);
        if (ttl <= TimeSpan.Zero) return CacheWriteDecision.Skip();

        long free = context.CapacityBytes;
        foreach (var entry in context.Entries)
        {
            if (entry.Key != value.Key) free -= entry.SizeBytes;
            else if (entry.SourceObservedAt > value.SourceObservedAt) return CacheWriteDecision.Skip();
        }

        var remove = new List<string>();
        if (free < value.SizeBytes)
        {
            double priority = CachePriority(value, context.Now);
            foreach (var entry in context.Entries.OrderBy(e => CachePriority(e, context.Now)))
            {
                if (entry.Key == value.Key) continue;
                if (CachePriority(entry, context.Now) > priority) return CacheWriteDecision.Skip();
                remove.Add(entry.Key);
                free += entry.SizeBytes;
                if (free >= value.SizeBytes) break;
            }
        }
        return CacheWriteDecision.Retain(ttl, remove.ToArray());
    }

    public EndpointSelectionDecision? SelectEndpoint(RoutingContext context, Random random)
    {
        EndpointInfo? best = null;
        double bestLoad = double.MaxValue;
        foreach (var api in context.Endpoints)
        {
            double load = (api.OutstandingCalls + 1.0) / (api.Slots * api.Speed);
            if (load < bestLoad)
            {
                bestLoad = load;
                best = api;
            }
        }
        if (best == null) return null;
        return EndpointSelectionDecision.Assign(best.Id);
    }

    public EndpointDecision ReviewEndpoint(EndpointContext context, Random random)
    {
        var endpoint = context.Endpoint;
        if (endpoint.Role == InstanceRole.Worker)
        {
            speeds[endpoint.Id] = endpoint.Speed;
            if (suspectUntil.TryGetValue(endpoint.Id, out var until) && context.Now < until)
                return EndpointDecision.Block();
            return EndpointDecision.Allow();
        }

        // После ошибки проверяем API короткой пробой перед возвратом в работу.
        if (endpoint.ProbeOutstanding) return EndpointDecision.Block();
        if (context.RecentResults.Count == 0) return EndpointDecision.Allow();
        var last = context.RecentResults[context.RecentResults.Count - 1];
        if (last.Outcome == RequestOutcome.Success) return EndpointDecision.Allow();
        if (last.IsProbe && (context.Now - last.Time).TotalSeconds < 0.5)
            return EndpointDecision.Block();
        return EndpointDecision.Probe();
    }

    // Приблизительная вероятность оплаты. Точное терпение клиента неизвестно.
    private static double PaymentChance(double finishSeconds)
    {
        if (finishSeconds <= 15) return 1;
        return Math.Max(0, (60 - finishSeconds) / 45);
    }

    public JobAssignmentDecision? SelectJobAssignment(JobSchedulingContext context, Random random)
    {
        if (context.AvailableWorkers.Count == 0 || context.QueuedJobs.Count == 0) return null;
        // Между возвратом задания в очередь и проверкой воркера может пройти до 250 мс.
        var worker = context.AvailableWorkers
            .Where(w => suspectUntil.GetValueOrDefault(w.Id) <= context.Now)
            .OrderByDescending(w => w.Speed).FirstOrDefault();
        if (worker == null) return null;
        speeds[worker.Id] = worker.Speed;

        JobInfo? best = null;
        double bestScore = 0;
        foreach (var job in context.QueuedJobs)
        {
            var request = job.Request;
            double age = (context.Now - request.CreatedAt).TotalSeconds;
            double duration = request.EstimatedWorkSeconds / worker.Speed + 0.15;
            // Сначала берём задания с большей ожидаемой выручкой за секунду.
            double score = (double)request.Revenue * PaymentChance(age + duration) / duration;
            if (score > bestScore)
            {
                best = job;
                bestScore = score;
            }
        }
        if (best == null) return JobAssignmentDecision.Reject(context.QueuedJobs[0].Id);
        return JobAssignmentDecision.Assign(best.Id, worker.Id);
    }

    public JobRecoveryDecision ReviewJob(JobRecoveryContext context, Random random)
    {
        var job = context.Job;
        if (job.WorkerId is not long id || job.AssignedAt == null)
            return JobRecoveryDecision.KeepWaiting();
        var lastSignal = job.LastHeartbeat ?? job.AssignedAt.Value;
        double silence = (context.Now - lastSignal).TotalSeconds;
        double limit = Math.Max(1, 3 * heartbeatInterval.TotalSeconds);
        if (silence < limit) return JobRecoveryDecision.KeepWaiting();

        // Могли потеряться только heartbeat. Даём начатой работе шанс завершиться.
        double speed = speeds.GetValueOrDefault(id, workerSpeed);
        double expected = job.Request.EstimatedWorkSeconds / speed;
        double running = (context.Now - job.AssignedAt.Value).TotalSeconds;
        bool workerReportedWithoutJob = lastHeartbeat.GetValueOrDefault(id) > lastSignal;
        if (!workerReportedWithoutJob && running < expected * 1.4 + limit && speeds.ContainsKey(id))
            return JobRecoveryDecision.KeepWaiting();
        if (job.Attempt >= 4) return JobRecoveryDecision.KeepWaiting();

        suspectUntil[id] = context.Now + TimeSpan.FromSeconds(limit);
        return JobRecoveryDecision.RequeueAfter(TimeSpan.FromMilliseconds(50));
    }

    public CapacityPlan ReviewCapacity(CapacityContext context, Random random)
    {
        var settings = context.Settings;
        var active = context.Instances.Where(i => i.State == InstanceState.Ready ||
                                                 i.State == InstanceState.Starting).ToList();
        var apis = active.Where(i => i.Role == InstanceRole.Api).ToList();
        var workers = active.Where(i => i.Role == InstanceRole.Worker).ToList();
        int busy = workers.Sum(w => w.AssignedJobs);
        int usefulJobs = 0;
        foreach (var job in context.QueuedJobs)
        {
            double age = (context.Now - job.Request.CreatedAt).TotalSeconds;
            double work = job.Request.EstimatedWorkSeconds / workerSpeed + 0.15;
            double finish = age + settings.Worker.StartupDelay.TotalSeconds + work;
            double income = (double)job.Request.Revenue * PaymentChance(finish);
            if (income > work * workerPrice / workerSlots) usefulJobs++;
        }

        // Одно задание занимает один слот, даже если его выполнение долгое.
        int wantedWorkers = (int)Math.Ceiling((busy + usefulJobs) / (double)workerSlots);
        if (usefulJobs > 0) lastWorkerDemand = context.Now;
        if ((context.Now - lastWorkerDemand).TotalSeconds < 5)
            wantedWorkers = Math.Max(wantedWorkers, workers.Count);

        int wantedApis = 1;
        if (context.PendingCalls >= settings.Api.Slots ||
            (context.PendingCalls > 0 && apis.All(a => a.Mode != EndpointMode.AllowTraffic)))
            lastApiPressure = context.Now;
        if ((context.Now - lastApiPressure).TotalSeconds < 4)
            wantedApis = Math.Max(2, (int)Math.Ceiling((double)context.PendingCalls / settings.Api.Slots));
        if ((context.Now - lastRequest).TotalSeconds > 5 && context.PendingCalls == 0)
            wantedApis = 0;

        // Не вытесняем занятых воркеров из-за краткого роста очереди API.
        int busyWorkers = workers.Count(w => w.AssignedJobs > 0);
        int apiBudget = settings.ComputeUnitLimit - busyWorkers * settings.Worker.ComputeUnits;
        int apiLimit = Math.Max(1, apiBudget / settings.Api.ComputeUnits);
        wantedApis = Math.Min(wantedApis, Math.Min(settings.MaximumApis, apiLimit));
        int remaining = settings.ComputeUnitLimit - wantedApis * settings.Api.ComputeUnits;
        wantedWorkers = Math.Min(wantedWorkers, settings.MaximumWorkers);
        wantedWorkers = Math.Min(wantedWorkers, remaining / settings.Worker.ComputeUnits);

        // При сокращении сначала освобождаем медленные простаивающие экземпляры.
        var retire = new List<long>();
        foreach (var api in apis.Where(a => a.OutstandingCalls == 0).OrderBy(a => a.Speed).Take(apis.Count - wantedApis))
            retire.Add(api.Id);
        foreach (var worker in workers.Where(w => w.AssignedJobs == 0).OrderBy(w => w.Speed).Take(workers.Count - wantedWorkers))
            retire.Add(worker.Id);
        return new CapacityPlan(wantedApis, wantedWorkers, retire);
    }

    // Адаптация медианы и MAD из первой лабораторной для разных видов RPC.
    private sealed class MedianMadPolicy : IRequestPolicy
    {
        private readonly Queue<RequestObservation> history = new();
        private double timeoutMs = 180;
        private int newResults;

        public TimeSpan GetTimeout(RequestContext context, Random random)
        {
            double wait = timeoutMs;
            if (context.Attempt > 1) wait = Math.Min(1200, 2 * wait);
            return TimeSpan.FromMilliseconds(wait);
        }

        public RetryDecision OnResult(RequestObservation observation, Random random)
        {
            history.Enqueue(observation);
            if (history.Count > 64) history.Dequeue();
            newResults++;
            if (newResults == 16)
            {
                newResults = 0;
                UpdateTimeout();
            }

            if (observation.Attempt >= 3 || observation.Outcome == RequestOutcome.Success ||
                observation.Outcome == RequestOutcome.Stale || observation.Outcome == RequestOutcome.PolicyRejected)
                return RetryDecision.NoRetry();

            int delay = observation.Attempt == 1 ? 40 : 120;
            return RetryDecision.RetryAfter(TimeSpan.FromMilliseconds(delay));
        }

        private void UpdateTimeout()
        {
            var times = new List<double>();
            int timeouts = 0;
            foreach (var result in history)
            {
                if (result.Outcome == RequestOutcome.Success) times.Add(result.Elapsed.TotalMilliseconds);
                if (result.Outcome == RequestOutcome.Timeout) timeouts++;
            }
            if (timeouts > history.Count * 0.10) timeoutMs *= 1.5;
            else if (timeouts <= history.Count * 0.02) timeoutMs *= 0.95;

            if (times.Count >= 8)
            {
                double median = Median(times);
                var deviations = new List<double>();
                foreach (double time in times) deviations.Add(Math.Abs(time - median));
                timeoutMs = Math.Max(timeoutMs, median + 3 * Median(deviations) + 10);
            }
            timeoutMs = Math.Clamp(timeoutMs, 160, 900);
        }

        private static double Median(List<double> values)
        {
            values.Sort();
            int middle = values.Count / 2;
            if (values.Count % 2 == 0) return (values[middle - 1] + values[middle]) / 2;
            return values[middle];
        }
    }
}
